# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Handles interactions with the Fabric API, including authentication and request management."""

import datetime
import json
import logging
import os
import re
import time
from collections.abc import Iterator
from typing import Optional
from urllib.parse import SplitResult, quote, unquote, urlsplit

import requests
from azure.core.credentials import TokenCredential
from azure.core.exceptions import (
    ClientAuthenticationError,
)

import fabric_cicd.constants as constants
from fabric_cicd._common._exceptions import InvokeError, TokenError
from fabric_cicd._common._http_tracer import HTTPTracer, HTTPTracerFactory
from fabric_cicd._common._validate_env_vars import VALID_GUID_REGEX, split_strict_url, validate_extra_headers

logger = logging.getLogger(__name__)

_RESOURCE_URL = "https://api.fabric.microsoft.com/.default"
_TOKEN_EXPIRY_BUFFER = datetime.timedelta(seconds=10)

_USER_AGENT = f"ms-fabric-cicd/{constants.VERSION}"

_OPERATION_ID_REGEX = re.compile(VALID_GUID_REGEX)
_OPERATION_PATH_REGEX = re.compile(r"/v1/operations/([0-9a-fA-F-]{36})")

_HOST_APP_ALLOWLIST_REGEX = re.compile(r"\Ams-fabric-cli/\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?\Z")


def _build_user_agent(host_app: Optional[str]) -> str:
    """Return the user-agent."""
    candidate = host_app.strip() if isinstance(host_app, str) else ""
    if candidate and _HOST_APP_ALLOWLIST_REGEX.match(candidate):
        return f"{candidate} (deploy; {_USER_AGENT})"

    return _USER_AGENT


class FabricEndpoint:
    """Handles interactions with the Fabric API, including authentication and request management."""

    def __init__(
        self,
        token_credential: TokenCredential,
        requests_module: requests = requests,
        http_tracer: Optional[HTTPTracer] = None,
        host_app: Optional[str] = None,
    ) -> None:
        """
        Initializes the FabricEndpoint instance, sets up the authentication token.

        Args:
            token_credential: The token credential.
            requests_module: The requests module.
            http_tracer: Optional HTTP tracer for debugging. If None, create using factory.
            host_app: Optional host-app identifier supplied by a trusted caller.
        """
        self.token_credential = token_credential
        self.requests = requests_module
        self.http_tracer = http_tracer if http_tracer is not None else HTTPTracerFactory.create()
        self.user_agent = _build_user_agent(host_app)
        self._token: Optional[str] = None
        self._token_expiry: Optional[datetime.datetime] = None

        # Eagerly validate credentials at init and cache the token
        self._get_token()

    def invoke(
        self,
        method: str,
        url: str,
        body: str = "{}",
        files: Optional[dict] = None,
        poll_long_running: bool = True,
        max_duration: Optional[int] = constants.RETRY_API_MAX_DURATION_SECONDS,
        **kwargs,
    ) -> dict:
        """
        Sends an HTTP request to the specified URL with the given method and body.

        Args:
            method: HTTP method to use for the request (e.g., 'GET', 'POST', 'PATCH', 'DELETE').
            url: URL to send the request to.
            body: The JSON body to include in the request. Defaults to an empty JSON object.
            files: The file path to be included in the request. Defaults to None.
            poll_long_running: A flag to poll for long-running operations. Defaults to True.
            max_duration: Maximum execution duration in seconds. Defaults to
                ``FABRIC_CICD_RETRY_API_MAX_DURATION_SECONDS`` environment variable, otherwise 300.
            **kwargs: Additional keyword arguments to pass to the method.
        """
        exit_loop = False
        iteration_count = 0
        long_running = False
        start_time = time.time()
        invoke_log_message = ""

        extra_headers = validate_extra_headers(constants.EXTRA_HEADERS, "EXTRA_HEADERS")

        while not exit_loop:
            try:
                headers = {
                    "Authorization": f"Bearer {self._get_token()}",
                    "User-Agent": self.user_agent,
                }
                if files is None:
                    headers["Content-Type"] = "application/json; charset=utf-8"

                headers.update(extra_headers)

                # Credentials and extra headers are only sent to a validated origin
                _validate_request_url(url)

                # Extra header values may be sensitive, so they are redacted from traces
                traced_headers = {k: ("<redacted>" if k in extra_headers else v) for k, v in headers.items()}
                self.http_tracer.capture_request(method, url, traced_headers, body, files)
                response = self.requests.request(
                    method=method, url=url, headers=headers, json=body, files=files, allow_redirects=False
                )
                self.http_tracer.capture_response(response)

                iteration_count += 1

                invoke_log_message = _format_invoke_log(response, method, url, body)

                # Handle expired authentication token
                if response.status_code == 401 and response.headers.get("x-ms-public-api-error-code") == "TokenExpired":
                    self._token = None  # Invalidate cache to force refresh
                    logger.info(f"{constants.INDENT}Microsoft Entra token expired. Retrying with refreshed token.")
                # Handle long-running operations without polling (e.g., for environment item publish)
                elif response.status_code == 202 and not poll_long_running:
                    # Accept 202, do not poll
                    exit_loop = True
                else:
                    exit_loop, method, url, body, long_running = _handle_response(
                        response,
                        method,
                        url,
                        body,
                        long_running,
                        iteration_count,
                        max_duration,
                        start_time,
                        **kwargs,
                    )

                # Log if reached to end of loop iteration
                if logger.isEnabledFor(logging.DEBUG):
                    logger.debug(invoke_log_message)

            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
                iteration_count += 1
                if max_duration is not None and time.time() - start_time >= max_duration:
                    logger.debug(invoke_log_message)
                    raise InvokeError(e, logger, invoke_log_message) from e
                handle_retry(
                    attempt=iteration_count,
                    base_delay=10,
                    max_duration=max_duration,
                    start_time=start_time,
                    prepend_message="Connection error encountered.",
                )

            except Exception as e:
                logger.debug(invoke_log_message)
                raise InvokeError(e, logger, invoke_log_message) from e

        end_time = time.time()
        logger.debug(f"Request completed in {end_time - start_time} seconds")

        if exit_loop:
            self.http_tracer.save()

        return {
            "header": dict(response.headers),
            "body": (response.json() if "application/json" in response.headers.get("Content-Type") else {}),
            "status_code": response.status_code,
        }

    def _get_token(self) -> str:
        """Gets a Microsoft Entra token, using a cached value if still valid."""
        if (
            self._token is not None
            and self._token_expiry is not None
            and self._token_expiry > datetime.datetime.now(datetime.timezone.utc) + _TOKEN_EXPIRY_BUFFER
        ):
            return self._token

        try:
            access_token = self.token_credential.get_token(_RESOURCE_URL)
            self._token = access_token.token
            self._token_expiry = datetime.datetime.fromtimestamp(access_token.expires_on, tz=datetime.timezone.utc)
            return self._token
        except ClientAuthenticationError as e:
            msg = f"Failed to acquire Microsoft Entra token. {e}"
            raise TokenError(msg, logger) from e
        except Exception as e:
            msg = f"An unexpected error occurred when generating the Microsoft Entra token. {e}"
            raise TokenError(msg, logger) from e


def iter_response_pages(endpoint: FabricEndpoint, url: str) -> Iterator[dict]:
    """
    Yields the response of each page of a Fabric list API.

    The next page is requested by adding the ``continuationToken`` found in the response body to the
    original URL, rather than by following ``continuationUri``, so that every page comes from the
    configured API host.
    https://learn.microsoft.com/en-us/rest/api/fabric/articles/pagination

    Args:
        endpoint: The FabricEndpoint object used to send the requests.
        url: The URL of the list API, without a continuation token.
    """
    page_url = url
    while True:
        response = endpoint.invoke(method="GET", url=page_url)
        yield response

        continuation_token = response["body"].get("continuationToken")
        if not continuation_token:
            return

        # Tokens are returned URL-encoded (e.g. "LDEsMTAwMDAwLDA%3D"), so decode first to avoid encoding them twice
        separator = "&" if "?" in url else "?"
        page_url = f"{url}{separator}continuationToken={quote(unquote(continuation_token), safe='')}"


def _sanitize_request_url(url: str) -> str:
    """Return only the path from an absolute URL, or a placeholder if it cannot be parsed."""
    try:
        parsed = urlsplit(url)
        hostname = parsed.hostname
        if not parsed.scheme or not hostname:
            return "<unparseable URL>"
    except (TypeError, ValueError):
        return "<unparseable URL>"

    return parsed.path


def _validate_request_url(url: str) -> None:
    """
    Validates the URL of an authenticated request.
    The URL must be an unambiguous absolute URL using HTTPS.

    Raises:
        ValueError: If the URL is not accepted.
    """
    try:
        parsed = split_strict_url(url)
    except (TypeError, ValueError) as e:
        msg = f"Cannot send request to <rejected URL>: {e}."
        raise ValueError(msg) from e
    safe_path = _sanitize_request_url(url)
    if parsed.scheme != "https":
        msg = f"Cannot send request to path '{safe_path}': URL must use the HTTPS scheme."
        raise ValueError(msg)
    if parsed.fragment or "#" in url:
        msg = f"Cannot send request to path '{safe_path}': URL must not contain a fragment."
        raise ValueError(msg)


def _operation_url(response: requests.Response, request_url: str, result: bool) -> str:
    """
    Builds the URL to poll a long-running operation's state or result from its validated
    ``x-ms-operation-id`` header, on the configured API root matching the request origin.
    The host of the Location header is never used.
    https://learn.microsoft.com/en-us/rest/api/fabric/articles/long-running-operation

    Args:
        response: The response that started or continued the long-running operation.
        request_url: The URL of the request that returned the response.
        result: Whether to build the Get Operation Result URL instead of the Get Operation State URL.

    Returns:
        str: The absolute URL to poll.
    """
    operation_id = response.headers.get("x-ms-operation-id")
    if operation_id is None and (match := _OPERATION_PATH_REGEX.fullmatch(split_strict_url(request_url).path)):
        # Polling responses may omit the header; reuse the ID of the operation URL built for the previous request
        operation_id = match.group(1)
    if not isinstance(operation_id, str) or not _OPERATION_ID_REGEX.fullmatch(operation_id):
        msg = f"Long-running operation returned a missing or invalid 'x-ms-operation-id' header: '{operation_id}'."
        raise ValueError(msg)

    request_parsed = split_strict_url(request_url)

    def normalized_origin(parsed_url: SplitResult) -> tuple[str, str, Optional[int]]:
        """Return a URL origin with normalized scheme, hostname, and effective port."""
        scheme = parsed_url.scheme.lower()
        hostname = (parsed_url.hostname or "").lower()
        port = parsed_url.port
        if port is None:
            port = {"https": 443, "http": 80}.get(scheme)
        return scheme, hostname, port

    request_origin = normalized_origin(request_parsed)
    configured_root = None
    for root in (constants.DEFAULT_API_ROOT_URL, constants.FABRIC_API_ROOT_URL):
        try:
            root_parsed = split_strict_url(root)
        except (TypeError, ValueError):
            continue
        root_origin = normalized_origin(root_parsed)
        if root_origin == request_origin:
            configured_root = f"{root_parsed.scheme}://{root_parsed.netloc}"
            break

    if configured_root is None:
        msg = "Long-running operation request was not sent to a configured API root."
        raise ValueError(msg)

    operation_url = f"{configured_root}/v1/operations/{operation_id}"
    return f"{operation_url}/result" if result else operation_url


def _handle_response(
    response: requests.Response,
    method: str,
    url: str,
    body: str,
    long_running: bool,
    iteration_count: int,
    max_duration: Optional[int] = None,
    start_time: Optional[float] = None,
) -> tuple:
    """
    Handles the response from an HTTP request, including retries, throttling, and token expiration.
    Technical debt: this method needs to be refactored to be more testable and requires less parameters.
    Initial approach is only temporary to support testing, but only temporary.

    Args:
        response: The response object from the HTTP request.
        method: The HTTP method used in the request.
        url: The URL used in the request.
        body: The JSON body used in the request.
        long_running: A boolean indicating if the operation is long-running.
        iteration_count: The current iteration count of the loop.
        max_duration: Maximum execution duration in seconds. Defaults to None.
        start_time: The start time of the request in seconds since epoch. Defaults to None.
    """
    exit_loop = False
    retry_after = response.headers.get("Retry-After", 60)

    # Handle long-running operations
    # https://learn.microsoft.com/en-us/rest/api/fabric/core/long-running-operations/get-operation-result
    if (response.status_code == 200 and long_running) or response.status_code == 202:
        request_url = url
        url = response.headers.get("Location")
        method = "GET"
        body = "{}"
        response_json = response.json() if response.text else {}

        if long_running:
            status = response_json.get("status")
            if status == "Succeeded":
                long_running = False
                # If location not included in operation success call, no body is expected to be returned
                exit_loop = url is None

            elif status == "Failed":
                response_error = response_json["error"]
                # Extract more details from the error message if available
                more_details = response_error.get("moreDetails", [])
                detail_messages = []
                for detail in more_details:
                    detail_msg = detail.get("message", "")
                    related = detail.get("relatedResource", {})
                    resource_id = related.get("resourceId", "")
                    resource_type = related.get("resourceType", "")
                    entry = f"[{detail.get('errorCode', '')}] {detail_msg}"
                    if resource_type:
                        entry += f" (Resource: {resource_type} {resource_id})"
                    detail_messages.append(entry)
                details_str = " | ".join(detail_messages) if detail_messages else ""
                msg = (
                    f"Operation failed. Error Code: {response_error['errorCode']}. "
                    f"Error Message: {response_error['message']}"
                )
                # Add more details to the error message when available
                if details_str:
                    msg += f". Details: {details_str}"
                raise Exception(msg)
            elif status == "Undefined":
                msg = f"Operation is in an undefined state. Full Body: {response_json}"
                raise Exception(msg)
            else:
                handle_retry(
                    attempt=iteration_count - 1,
                    base_delay=0.5,
                    response_retry_after=retry_after,
                    max_duration=max_duration,
                    start_time=start_time,
                    prepend_message=f"{constants.INDENT}Operation in progress.",
                )
        else:
            if url is None:
                # No Location header means operation completed immediately
                exit_loop = True
            else:
                # We check for system level config for retry delay override, e.g. in unit
                # tests where we want to rip through thousands of API calls quickly. If not
                # set, e.g. at runtime, we use normal polling delay of default 1 second.
                time.sleep(float(os.environ.get(constants.EnvVar.RETRY_DELAY_OVERRIDE_SECONDS.value, 1)))
                long_running = True

        # The Location header only signals that there is a state or result to fetch; its URL is not followed
        if not exit_loop and url is not None:
            url = _operation_url(response, request_url, result=not long_running)

    # Handle successful responses
    elif response.status_code in {200, 201} or (
        # Valid response for environmentlibrariesnotfound
        response.status_code == 404
        and response.headers.get("x-ms-public-api-error-code") == "EnvironmentLibrariesNotFound"
    ):
        exit_loop = True

    # Handle API throttling
    elif response.status_code == 429:
        handle_retry(
            attempt=iteration_count,
            base_delay=10,
            max_duration=max_duration,
            start_time=start_time,
            response_retry_after=retry_after,
            prepend_message="API is throttled.",
        )

    # Handle internal server errors via retry,
    # rather than failing the deployment run
    elif response.status_code == 500:
        handle_retry(
            attempt=iteration_count,
            base_delay=10,
            max_duration=max_duration,
            start_time=start_time,
            response_retry_after=retry_after,
            prepend_message="Server error encountered.",
        )

    # Handle unauthorized access
    elif response.status_code == 401 and response.headers.get("x-ms-public-api-error-code") == "Unauthorized":
        msg = f"The executing identity is not authorized to call {method} on '{url}'."
        raise Exception(msg)

    # Handle item name conflicts
    elif (
        response.status_code == 400
        and response.headers.get("x-ms-public-api-error-code") == "ItemDisplayNameNotAvailableYet"
    ):
        handle_retry(
            attempt=iteration_count,
            base_delay=constants.RETRY_BASE_DELAY_SECONDS,
            max_duration=constants.RETRY_MAX_DURATION_SECONDS,
            start_time=start_time,
            response_retry_after=constants.RETRY_AFTER_SECONDS,
            prepend_message="Item name is reserved.",
        )

    # Handle scenario where library removed from environment before being removed from repo
    elif response.status_code == 400 and "is not present in the environment." in response.json().get(
        "message", "No message provided"
    ):
        msg = (
            f"Deployment attempted to remove a library that is not present in the environment. "
            f"Description: {response.json().get('message')}"
        )
        raise Exception(msg)

    # Handle unsupported principal type
    elif (
        response.status_code == 400
        and response.headers.get("x-ms-public-api-error-code") == "PrincipalTypeNotSupported"
    ):
        msg = f"The executing principal type is not supported to call {method} on '{url}'."
        raise Exception(msg)

    # Handle unsupported item types
    elif response.status_code == 403 and response.reason == "FeatureNotAvailable":
        msg = f"Item type not supported. Description: {response.reason}"
        raise Exception(msg)

    # Redirects are not followed so that credentials are only sent to validated URLs
    elif 300 <= response.status_code < 400:
        msg = f"Unexpected redirect (HTTP {response.status_code}) calling {method} on '{url}'. Redirects are not followed."
        raise Exception(msg)

    # Handle unexpected errors
    else:
        err_msg = (
            f" Message: {response.json()['message']}.  {response.json().get('moreDetails', '')}"
            if "application/json" in (response.headers.get("Content-Type") or "")
            else ""
        )
        msg = f"Unhandled error occurred calling {method} on '{url}'.{err_msg}"
        raise Exception(msg)

    return exit_loop, method, url, body, long_running


def handle_retry(
    attempt: int,
    base_delay: float,
    response_retry_after: float = 60,
    prepend_message: str = "",
    max_duration: Optional[int] = None,
    start_time: Optional[float] = None,
) -> None:
    """
    Handles retry logic with exponential backoff based on the response, retrying
    until the maximum duration is reached.

    Args:
        attempt: The current attempt number.
        base_delay: Base delay in seconds for backoff.
        response_retry_after: The value of the Retry-After header from the response.
        prepend_message: Message to prepend to the retry log.
        max_duration: Maximum execution duration in seconds. If None, retries indefinitely.
        start_time: The start time of the request in seconds since epoch. Required if max_duration is set.
    """
    if max_duration is None or (start_time is not None and time.time() - start_time < max_duration):
        retry_delay_override = os.environ.get(constants.EnvVar.RETRY_DELAY_OVERRIDE_SECONDS.value)
        if retry_delay_override is not None:
            delay = float(retry_delay_override)
        else:
            retry_after = float(response_retry_after)
            base_delay = float(base_delay)
            delay = min(retry_after, base_delay * (2**attempt))

        # modify output for proper plurality and formatting
        delay_str = f"{delay:.0f}" if delay.is_integer() else f"{delay:.2f}"
        second_str = "second" if delay == 1 else "seconds"
        prepend_message += " " if prepend_message else ""

        logger.info(
            f"{constants.INDENT}{prepend_message}Checking again in {delay_str} {second_str} (Attempt {attempt})..."
        )
        time.sleep(delay)
    else:
        elapsed = time.time() - start_time if start_time is not None else 0
        msg = f"Maximum execution duration ({max_duration} seconds) exceeded after {elapsed:.1f} seconds."
        raise Exception(msg)


def _format_invoke_log(response: requests.Response, method: str, url: str, body: str) -> str:
    """
    Format the log message for the invoke method.

    Args:
        response: The response object from the HTTP request.
        method: The HTTP method used in the request.
        url: The URL used in the request.
        body: The JSON body used in the request.
    """
    message = [
        f"\nURL: {url}",
        f"Method: {method}",
        (f"Request Body:\n{json.dumps(body, indent=4)}" if body else "Request Body: None"),
    ]
    if response is not None:
        message.extend([
            f"Response Status: {response.status_code}",
            "Response Headers:",
            json.dumps(dict(response.headers), indent=4),
            "Response Body:",
            (
                json.dumps(response.json(), indent=4)
                if response.headers.get("Content-Type") == "application/json"
                else response.text
            ),
            "",
        ])

    return "\n".join(message)
