from flask import Blueprint, jsonify, request, render_template
import logging
import gc
import datetime
from databricks_connection import DatabricksConnection
from cache import CacheSingleton  # Import cache from app.py
from genie_service import (
    start_new_conversation,
    continue_conversation,
    get_access_token,
)

cache = CacheSingleton.get_cache()
lru_cache = CacheSingleton.get_lru_cache()


# Create blueprint
parks_bp = Blueprint("parks", __name__)
logger = logging.getLogger(__name__)


@parks_bp.route("/api/debug/genie-auth")
def debug_genie_auth():
    """Debug endpoint to test Genie authentication."""
    try:
        token = get_access_token()
        return jsonify(
            {
                "success": True,
                "token_length": len(token) if token else 0,
                "token_preview": token[:20] + "..." if len(token) > 20 else token,
            }
        )
    except Exception as e:
        logger.error(f"Error getting access token: {str(e)}")
        return jsonify({"error": str(e)}), 500


@parks_bp.route("/api/parks")
@cache.cached(timeout=3600)
def get_parks():
    """Get all available parks."""
    # logger.info("Fetching parks data...")
    parks = DatabricksConnection.get_available_parks()
    # logger.info(f"Retrieved {len(parks)} parks")
    return jsonify(parks)


@parks_bp.route("/api/data")
def get_data():
    # Get parameters from request
    target_date = request.args.get(
        "date", datetime.date.today().strftime("%Y-%m-%d")
    )  # Default to today
    time_str = request.args.get("time")
    park_id = request.args.get("park_id") or "DL"

    logger.info(
        f"Data request - date: {target_date}, time: {time_str}, park: {park_id}"
    )

    # Create LRU cache key for time-based data
    lru_key = f"{target_date}_{time_str}_{park_id}"

    # Check LRU cache first (for time-based data)
    cached_data = lru_cache.get(lru_key)
    if cached_data is not None:
        logger.info(
            f"Returning cached data from LRU cache ({len(cached_data)} data points)"
        )
        return jsonify(cached_data)

    @cache.cached(timeout=300, key_prefix=f"data_{target_date}_{time_str}_{park_id}")
    def fetch_data():
        logger.info(f"Fetching data from Databricks...")
        data = DatabricksConnection.get_all_data_for_date(
            target_date, park_id, time_str
        )
        logger.info(f"Retrieved {len(data)} data points")
        if not data:
            logger.warning("No data returned from Databricks query")
        else:
            # logger.info(f"Sample data point: {data[0]}")
            pass
        return data

    try:
        data = fetch_data()

        # Store in LRU cache for faster subsequent access
        lru_cache.set(lru_key, data)

        logger.info(f"Returning {len(data)} data points")
        return jsonify(data)
    except Exception as e:
        logger.error(f"Error fetching data: {str(e)}")
        return jsonify({"error": str(e)}), 500


@parks_bp.route("/api/financials")
def get_financials():
    """Get financial data including restaurant revenue."""
    target_date = request.args.get("date", datetime.date.today().strftime("%Y-%m-%d"))
    time_str = request.args.get("time", "23:59:59")  # Default to end of day
    park_id = request.args.get("park_id", "DL")
    avg_spend_per_visit = request.args.get(
        "avg_spend_per_visit", "43.57"
    )  # Default to $43.57

    logger.info(
        f"Financial data request - date: {target_date}, time: {time_str}, park: {park_id}, avg_spend: ${avg_spend_per_visit}"
    )

    @cache.cached(
        timeout=60,
        key_prefix=f"financials_{target_date}_{time_str}_{park_id}_{avg_spend_per_visit}",
    )
    def fetch_financial_data():
        logger.info(f"Fetching financial data from Databricks...")
        data = DatabricksConnection.get_restaurant_financials(
            target_date, time_str, park_id, avg_spend_per_visit
        )
        # logger.info(f"Retrieved financial data: {data}")
        return data

    try:
        data = fetch_financial_data()
        return jsonify(data)
    except Exception as e:
        logger.error(f"Error fetching financial data: {str(e)}")
        return jsonify({"error": str(e)}), 500


@parks_bp.route("/api/staff-planning")
def get_staff_planning():
    """Get staff planning data with quadrant-based visitor aggregation."""
    target_date = request.args.get("date", datetime.date.today().strftime("%Y-%m-%d"))
    time_str = request.args.get("time", "12:00:00")  # Default to noon
    park_id = request.args.get("park_id", "DL")

    logger.info(
        f"Staff planning data request - date: {target_date}, time: {time_str}, park: {park_id}"
    )

    @cache.cached(
        timeout=30,
        key_prefix=f"staff_planning_{target_date}_{time_str}_{park_id}",
    )
    def fetch_staff_planning_data():
        logger.info(f"Fetching staff planning data from Databricks...")
        data = DatabricksConnection.get_staff_planning(target_date, time_str, park_id)
        return data

    try:
        data = fetch_staff_planning_data()
        return jsonify(data)
    except Exception as e:
        logger.error(f"Error fetching staff planning data: {str(e)}")
        return jsonify({"error": str(e)}), 500


@parks_bp.route("/api/genie/start-conversation", methods=["POST"])
def start_genie_conversation():
    """Start a new Genie conversation."""
    try:
        data = request.get_json()
        question = data.get("question", "Hello")

        logger.info(f"Starting new Genie conversation with question: {question}")

        conversation_id, result, query_text = start_new_conversation(question)

        if conversation_id is None:
            return jsonify({"error": result}), 500

        response_data = {
            "conversation_id": conversation_id,
            "response": result,
            "query_text": query_text,
        }

        # If result is a list (data), format it properly
        if isinstance(result, list):
            response_data["has_data"] = True
            response_data["data"] = result
        else:
            response_data["has_data"] = False
            response_data["text"] = result

        return jsonify(response_data)

    except Exception as e:
        logger.error(f"Error starting Genie conversation: {str(e)}")
        return jsonify({"error": str(e)}), 500


@parks_bp.route("/api/optimized-staffing")
def get_optimized_staffing():
    """Get optimized sanitation staff allocation to prevent trash alerts."""
    target_date = request.args.get("date", datetime.date.today().strftime("%Y-%m-%d"))
    time_str = request.args.get("time", "12:00:00")  # Default to noon
    park_id = request.args.get("park_id", "DL")

    logger.info(
        f"Optimized staffing request - date: {target_date}, time: {time_str}, park: {park_id}"
    )

    @cache.cached(
        timeout=3600,  # Cache for 1 hour to maintain consistency
        key_prefix=f"optimized_staffing_{target_date}_{time_str.split(':')[0]}_{park_id}",  # Key by hour, not minute
    )
    def fetch_optimized_staffing_data():
        logger.info(f"Fetching optimized staffing data from Databricks...")
        data = DatabricksConnection.get_optimized_staffing(
            target_date, time_str, park_id
        )
        return data

    try:
        data = fetch_optimized_staffing_data()
        return jsonify(data)
    except Exception as e:
        logger.error(f"Error fetching optimized staffing data: {str(e)}")
        return jsonify({"error": str(e)}), 500


@parks_bp.route("/api/genie/continue-conversation", methods=["POST"])
def continue_genie_conversation():
    """Continue an existing Genie conversation."""
    try:
        data = request.get_json()
        conversation_id = data.get("conversation_id")
        question = data.get("question")

        if not conversation_id or not question:
            return jsonify({"error": "Missing conversation_id or question"}), 400

        logger.info(
            f"Continuing Genie conversation {conversation_id} with question: {question}"
        )

        result, query_text = continue_conversation(conversation_id, question)

        response_data = {"response": result, "query_text": query_text}

        # If result is a list (data), format it properly
        if isinstance(result, list):
            response_data["has_data"] = True
            response_data["data"] = result
        else:
            response_data["has_data"] = False
            response_data["text"] = result

        return jsonify(response_data)

    except Exception as e:
        logger.error(f"Error continuing Genie conversation: {str(e)}")
        return jsonify({"error": str(e)}), 500
