import time
import requests
import os
from dotenv import load_dotenv
from typing import Dict, Any, Optional, List, Union, Tuple
import logging
import backoff
import uuid
from databricks.sdk.core import Config, oauth_service_principal

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

load_dotenv()

# Load environment variables
SPACE_ID = os.environ.get("GENIE_SPACE_ID") or ""
DATABRICKS_HOST = os.environ.get("DATABRICKS_HOST") or ""
CLIENT_ID = os.environ.get("DATABRICKS_CLIENT_ID") or ""
CLIENT_SECRET = os.environ.get("DATABRICKS_CLIENT_SECRET") or ""

# Validate required environment variables
if not SPACE_ID:
    raise ValueError("GENIE_SPACE_ID environment variable is required")
if not DATABRICKS_HOST:
    raise ValueError("DATABRICKS_HOST environment variable is required")
if not CLIENT_ID:
    raise ValueError("DATABRICKS_CLIENT_ID environment variable is required")
if not CLIENT_SECRET:
    raise ValueError("DATABRICKS_CLIENT_SECRET environment variable is required")

# Type assertion after validation - use assert for type narrowing
assert SPACE_ID is not None
assert DATABRICKS_HOST is not None
assert CLIENT_ID is not None
assert CLIENT_SECRET is not None


def get_access_token() -> str:
    """
    Get an access token using OAuth service principal authentication.
    Uses the same approach as databricks_connection.py
    """
    config = Config(
        host=f"https://{DATABRICKS_HOST}",
        client_id=CLIENT_ID,
        client_secret=CLIENT_SECRET,
    )
    # oauth_service_principal returns a function, so we need to call it
    credential_provider = oauth_service_principal(config)
    credentials = credential_provider()

    # Handle different possible credential formats
    if isinstance(credentials, dict):
        # Try different possible keys for the access token
        for key in ["access_token", "token", "bearer_token"]:
            if key in credentials:
                return credentials[key]

        # Check for Authorization header format
        if "Authorization" in credentials:
            auth_header = credentials["Authorization"]
            if auth_header.startswith("Bearer "):
                return auth_header[7:]  # Remove "Bearer " prefix
            return auth_header

    else:
        # If credentials is an object with an access_token attribute
        if hasattr(credentials, "access_token"):
            return getattr(credentials, "access_token")
        elif hasattr(credentials, "token"):
            return getattr(credentials, "token")

    # If all else fails, convert to string and hope for the best
    logger.warning(f"Unexpected credentials format: {type(credentials)}, {credentials}")
    return str(credentials)


class GenieClient:
    def __init__(self, host: str, space_id: str):
        self.host = host
        self.space_id = space_id
        self.update_headers()

        self.base_url = f"https://{host}/api/2.0/genie/spaces/{space_id}"

    def update_headers(self) -> None:
        """Update headers with fresh token from OAuth service principal"""
        self.headers = {
            "Authorization": f"Bearer {get_access_token()}",
            "Content-Type": "application/json",
        }

    @backoff.on_exception(
        backoff.expo,
        Exception,
        max_tries=5,
        factor=2,
        jitter=backoff.full_jitter,
        on_backoff=lambda details: logger.warning(
            f"API request failed. Retrying in {details.get('wait', 0):.2f} seconds (attempt {details.get('tries', 0)})"
        ),
    )
    def start_conversation(self, question: str) -> Dict[str, Any]:
        """Start a new conversation with the given question"""
        self.update_headers()  # Refresh token before API call
        url = f"{self.base_url}/start-conversation"
        payload = {"content": question}

        response = requests.post(url, headers=self.headers, json=payload)
        response.raise_for_status()
        return response.json()

    @backoff.on_exception(
        backoff.expo,
        Exception,  # Retry on any exception
        max_tries=5,
        factor=2,
        jitter=backoff.full_jitter,
        on_backoff=lambda details: logger.warning(
            f"API request failed. Retrying in {details.get('wait', 0):.2f} seconds (attempt {details.get('tries', 0)})"
        ),
    )
    def send_message(self, conversation_id: str, message: str) -> Dict[str, Any]:
        """Send a follow-up message to an existing conversation"""
        self.update_headers()  # Refresh token before API call
        url = f"{self.base_url}/conversations/{conversation_id}/messages"
        payload = {"content": message}

        response = requests.post(url, headers=self.headers, json=payload)
        response.raise_for_status()
        return response.json()

    @backoff.on_exception(
        backoff.expo,
        Exception,  # Retry on any exception
        max_tries=5,
        factor=2,
        jitter=backoff.full_jitter,
        on_backoff=lambda details: logger.warning(
            f"API request failed. Retrying in {details.get('wait', 0):.2f} seconds (attempt {details.get('tries', 0)})"
        ),
    )
    def get_message(self, conversation_id: str, message_id: str) -> Dict[str, Any]:
        """Get the details of a specific message"""
        self.update_headers()  # Refresh token before API call
        url = f"{self.base_url}/conversations/{conversation_id}/messages/{message_id}"

        response = requests.get(url, headers=self.headers)
        response.raise_for_status()
        return response.json()

    @backoff.on_exception(
        backoff.expo,
        Exception,  # Retry on any exception
        max_tries=5,
        factor=2,
        jitter=backoff.full_jitter,
        on_backoff=lambda details: logger.warning(
            f"API request failed. Retrying in {details.get('wait', 0):.2f} seconds (attempt {details.get('tries', 0)})"
        ),
    )
    def get_query_result(
        self, conversation_id: str, message_id: str, attachment_id: str
    ) -> Dict[str, Any]:
        """Get the query result using the attachment_id endpoint"""
        self.update_headers()  # Refresh token before API call
        url = f"{self.base_url}/conversations/{conversation_id}/messages/{message_id}/attachments/{attachment_id}/query-result"

        response = requests.get(url, headers=self.headers)
        response.raise_for_status()
        result = response.json()

        # Extract data_array from the correct nested location
        data_array = []
        if "statement_response" in result:
            if "result" in result["statement_response"]:
                data_array = result["statement_response"]["result"].get(
                    "data_array", []
                )

        return {
            "data_array": data_array,
            "schema": result.get("statement_response", {})
            .get("manifest", {})
            .get("schema", {}),
        }

    @backoff.on_exception(
        backoff.expo,
        Exception,  # Retry on any exception
        max_tries=5,
        factor=2,
        jitter=backoff.full_jitter,
        on_backoff=lambda details: logger.warning(
            f"API request failed. Retrying in {details.get('wait', 0):.2f} seconds (attempt {details.get('tries', 0)})"
        ),
    )
    def execute_query(
        self, conversation_id: str, message_id: str, attachment_id: str
    ) -> Dict[str, Any]:
        """Execute a query using the attachment_id endpoint"""
        self.update_headers()  # Refresh token before API call
        url = f"{self.base_url}/conversations/{conversation_id}/messages/{message_id}/attachments/{attachment_id}/execute-query"

        response = requests.post(url, headers=self.headers)
        response.raise_for_status()
        return response.json()

    def wait_for_message_completion(
        self,
        conversation_id: str,
        message_id: str,
        timeout: int = 300,
        poll_interval: int = 2,
    ) -> Dict[str, Any]:
        """
        Wait for a message to reach a terminal state (COMPLETED, ERROR, etc.).

        Args:
            conversation_id: The ID of the conversation
            message_id: The ID of the message
            timeout: Maximum time to wait in seconds
            poll_interval: Time between status checks in seconds

        Returns:
            The completed message
        """

        start_time = time.time()
        attempt = 1

        while time.time() - start_time < timeout:

            message = self.get_message(conversation_id, message_id)
            status = message.get("status")

            if status in ["COMPLETED", "ERROR", "FAILED"]:
                return message

            time.sleep(poll_interval)
            attempt += 1

        raise TimeoutError(f"Message processing timed out after {timeout} seconds")


def start_new_conversation(
    question: str,
) -> Tuple[Optional[str], Union[str, List[Dict[str, Any]]], Optional[str]]:
    """
    Start a new conversation with Genie.

    Args:
        question: The initial question

    Returns:
        Tuple containing:
        - conversation_id: The new conversation ID (or None if error)
        - response: Either text or list of dictionaries for data
        - query_text: SQL query text if applicable, otherwise None
    """

    client = GenieClient(host=DATABRICKS_HOST, space_id=SPACE_ID)

    try:
        # Start a new conversation
        response = client.start_conversation(question)
        conversation_id = response.get("conversation_id")
        message_id = response.get("message_id")

        if not conversation_id or not message_id:
            return (
                None,
                "Failed to start conversation - missing conversation or message ID",
                None,
            )

        # Wait for the message to complete
        complete_message = client.wait_for_message_completion(
            conversation_id, message_id
        )

        # Process the response
        result, query_text = process_genie_response(
            client, conversation_id, message_id, complete_message
        )

        return conversation_id, result, query_text

    except Exception as e:
        return None, f"Sorry, an error occurred: {str(e)}. Please try again.", None


def continue_conversation(
    conversation_id: str, question: str
) -> Tuple[Union[str, List[Dict[str, Any]]], Optional[str]]:
    """
    Send a follow-up message in an existing conversation.

    Args:
        conversation_id: The existing conversation ID
        question: The follow-up question

    Returns:
        Tuple containing:
        - response: Either text or list of dictionaries for data
        - query_text: SQL query text if applicable, otherwise None
    """
    logger.info(
        f"Continuing conversation {conversation_id} with question: {question[:30]}..."
    )

    client = GenieClient(host=DATABRICKS_HOST, space_id=SPACE_ID)

    try:
        # Send follow-up message in existing conversation
        response = client.send_message(conversation_id, question)
        message_id = response.get("message_id")

        if not message_id:
            return "Failed to send message - missing message ID", None

        # Wait for the message to complete
        complete_message = client.wait_for_message_completion(
            conversation_id, message_id
        )

        # Process the response
        result, query_text = process_genie_response(
            client, conversation_id, message_id, complete_message
        )

        return result, query_text

    except Exception as e:
        # Handle specific errors
        if "429" in str(e) or "Too Many Requests" in str(e):
            return (
                "Sorry, the system is currently experiencing high demand. Please try again in a few moments.",
                None,
            )
        elif "Conversation not found" in str(e):
            return (
                "Sorry, the previous conversation has expired. Please try your query again to start a new conversation.",
                None,
            )
        else:
            logger.error(f"Error continuing conversation: {str(e)}")
            return f"Sorry, an error occurred: {str(e)}", None


def process_genie_response(
    client, conversation_id, message_id, complete_message
) -> Tuple[Union[str, List[Dict[str, Any]]], Optional[str]]:
    """
    Process the response from Genie

    Args:
        client: The GenieClient instance
        conversation_id: The conversation ID
        message_id: The message ID
        complete_message: The completed message response

    Returns:
        Tuple containing:
        - result: Either text or list of dictionaries for data
        - query_text: SQL query text if applicable, otherwise None
    """
    # Check attachments first
    attachments = complete_message.get("attachments", [])
    for attachment in attachments:
        attachment_id = attachment.get("attachment_id")

        # If there's text content in the attachment, return it
        if "text" in attachment and "content" in attachment["text"]:
            return attachment["text"]["content"], None

        # If there's a query, get the result
        elif "query" in attachment:
            query_text = attachment.get("query", {}).get("query", "")
            query_result = client.get_query_result(
                conversation_id, message_id, attachment_id
            )

            data_array = query_result.get("data_array", [])
            schema = query_result.get("schema", {})
            columns = [col.get("name") for col in schema.get("columns", [])]

            # If we have data, return as list of dictionaries (like databricks_connection)
            if data_array:
                # If no columns from schema, create generic ones
                if not columns and data_array and len(data_array) > 0:
                    columns = [f"column_{i}" for i in range(len(data_array[0]))]

                # Convert to list of dictionaries using zip (same as databricks_connection)
                result_dicts = [dict(zip(columns, row)) for row in data_array]
                return result_dicts, query_text

    # If no attachments or no data in attachments, return text content
    if "content" in complete_message:
        return complete_message.get("content", ""), None

    return "No response available", None


def genie_query(
    question: str,
) -> Union[Tuple[str, Optional[str]], Tuple[List[Dict[str, Any]], str]]:
    """
    Main entry point for querying Genie.

    Args:
        question: The question to ask

    Returns:
        Tuple containing either:
        - (text_response, None) for text responses
        - (list_of_dicts, sql_query) for data responses
    """
    try:
        # Start a new conversation for each query
        conversation_id, result, query_text = start_new_conversation(question)
        if isinstance(result, list):
            return result, query_text or ""
        else:
            return result, query_text

    except Exception as e:
        logger.error(f"Error in conversation: {str(e)}. Please try again.")
        return f"Sorry, an error occurred: {str(e)}. Please try again.", None
