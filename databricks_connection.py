from typing import Optional, List, Dict, Any, Tuple, Union
from databricks import sql
from databricks.sql.client import Connection
from databricks.sdk.core import Config, oauth_service_principal
import os
from dotenv import load_dotenv
import datetime
import time
import logging
from typing import Optional

server_hostname = os.getenv("DATABRICKS_HOST")
http_path = f"/sql/1.0/warehouses/{os.getenv('DATABRICKS_SQL_WAREHOUSE')}"

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DatabricksConnection:
    """
    A singleton class that manages a single Databricks SQL connection with a TTL.
    The connection is automatically recreated after the TTL expires.
    """

    _instance: Optional[Connection] = None
    _last_connection_time: Optional[float] = None
    _connection_ttl_seconds: int = 3600  # Connection TTL in seconds (60 minutes)

    @classmethod
    def get_connection(cls) -> Connection:
        """
        Get the current Databricks connection, creating a new one if necessary.
        The connection will be recreated if it's older than the TTL.

        Returns:
            Connection: A Databricks SQL connection
        """
        current_time = time.time()

        # Check if we need to create a new connection
        if (
            cls._instance is None
            or cls._last_connection_time is None
            or current_time - cls._last_connection_time > cls._connection_ttl_seconds
        ):

            # Close existing connection if it exists
            if cls._instance is not None:
                try:
                    cls._instance.close()
                except Exception as e:
                    logger.error(f"Error closing existing connection: {str(e)}")

            # Create new connection
            cls._instance = connect_to_databricks()
            cls._last_connection_time = current_time
            # logger.info("Created new Databricks connection")

        return cls._instance

    @classmethod
    def close_connection(cls):
        """
        Close the current connection if it exists.
        This will reset the singleton instance and last connection time.
        """
        if cls._instance is not None:
            try:
                cls._instance.close()
                cls._instance = None
                cls._last_connection_time = None
                # logger.info("Closed Databricks connection")
            except Exception as e:
                logger.error(f"Error closing connection: {str(e)}")

    @classmethod
    def get_available_parks(cls) -> List[Dict[str, Any]]:
        """
        Fetch all available parks from the parks table.

        Returns:
            List of dictionaries containing park information
        """
        catalog = os.getenv("DATABRICKS_CATALOG", "shared")
        schema = os.getenv("DATABRICKS_SCHEMA", "live_experiences")

        query_str = f"""
            SELECT
                park_id,
                park_name,
                center_lat,
                center_lng,
                bounds_sw_lat,
                bounds_sw_lng,
                bounds_ne_lat,
                bounds_ne_lng,
                ticket_price
            FROM {catalog}.{schema}.parks
            ORDER BY park_name
        """
        # logger.info(f"Executing parks query: {query_str}")
        parks_data = query(query_str)
        # logger.info(f"Found {len(parks_data)} parks")
        return parks_data

    @classmethod
    def get_all_data_for_date(
        cls, target_date: str, park_id: str = "DL", time_str: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """
        Fetch all attraction data for a specific date and park from the materialized view.

        Args:
            target_date: Date string in format "YYYY-MM-DD"
            park_id: Park ID to filter by (defaults to "DL" for Disneyland)
            time_str: Optional time string in format "HH:MM:SS" to filter by specific time

        Returns:
            List of dictionaries containing all attraction data for the date and park
        """
        target_date_str = target_date

        time_filter = (
            f"AND hour(`ts`) = {time_str.split(':')[0]} AND minute(`ts`) = {time_str.split(':')[1]}"
            if time_str
            else ""
        )

        # Use materialized view for aggregated data
        catalog = os.getenv("DATABRICKS_CATALOG", "shared")
        schema = os.getenv("DATABRICKS_SCHEMA", "live_experiences")

        # Use the new movement_5min_agg table (created by movement_aggregator.py)
        movement_table = os.getenv("MOVEMENT_AGG_TABLE", "movement_5min_agg")

        query_str = f"""
            WITH aggregated_data AS (
                SELECT
                    `ts` as `timestamp`,
                    latitude,
                    longitude,
                    state,
                    v.age,
                    ma.reroute_reason,
                    most_people_riding_attraction,
                    most_people_riding_count,
                    most_people_waiting_attraction,
                    most_people_waiting_count,
                    -- Weather data
                    CLOUD_COVER_PERC_TOTAL,
                    HUMIDITY_RELATIVE,
                    INDEX_ACCULUMEN_BRIGHTNESS,
                    INDEX_UV,
                    MINUTES_OF_SUN,
                    PRECIPITATION_INTENSITY,
                    PRECIPITATION_LWE,
                    PRECIPITATION_PROBABILITY,
                    TEMPERATURE,
                    TEMPERATURE_REALFEEL,
                    TEMPERATURE_REALFEEL_SHADE,
                    THUNDERSTORM_PROBABILITY,
                    VISIBILITY,
                    WIND_GUST,
                    WIND_SPEED,
                    v.weather_balk_probability,
                    COUNT(*) as count
                FROM {catalog}.{schema}.{movement_table} ma
                JOIN {catalog}.{schema}.visitor v ON ma.visitor_id = v.visitor_id
                WHERE DATE(ma.base_date) = '{target_date_str}'
                AND ma.park_id = '{park_id}'
                {time_filter}
                GROUP BY `ts`, latitude, longitude, state, v.age, ma.reroute_reason, most_people_riding_attraction, most_people_riding_count,
                         most_people_waiting_attraction, most_people_waiting_count,
                         CLOUD_COVER_PERC_TOTAL, HUMIDITY_RELATIVE, INDEX_ACCULUMEN_BRIGHTNESS, INDEX_UV,
                         MINUTES_OF_SUN, PRECIPITATION_INTENSITY, PRECIPITATION_LWE, PRECIPITATION_PROBABILITY,
                         TEMPERATURE, TEMPERATURE_REALFEEL, TEMPERATURE_REALFEEL_SHADE, THUNDERSTORM_PROBABILITY,
                         VISIBILITY, WIND_GUST, WIND_SPEED, v.weather_balk_probability
            )
            SELECT
                `timestamp`,
                latitude,
                longitude,
                SUM(CASE WHEN state = 'WAITING' THEN count ELSE 0 END) as waiting_count,
                SUM(CASE WHEN state = 'RIDING' THEN count ELSE 0 END) as at_ride_count,
                SUM(CASE WHEN state = 'WALKING' THEN count ELSE 0 END) as in_transit_count,
                SUM(CASE WHEN state IN ('WAITING', 'RIDING', 'WALKING') THEN count ELSE 0 END) as active_visitors,
                SUM(CASE WHEN state NOT IN ('WAITING', 'RIDING', 'WALKING') OR state IS NULL THEN count ELSE 0 END) as other_state_visitors,
                SUM(CASE WHEN age > 18 THEN count ELSE 0 END) as adult_count,
                SUM(count) as value,
                -- Include reroute statistics
                SUM(CASE WHEN reroute_reason IS NOT NULL THEN count ELSE 0 END) as rerouted_count,
                SUM(CASE WHEN reroute_reason LIKE '%shelter%' THEN count ELSE 0 END) as seeking_shelter_count,
                SUM(CASE WHEN reroute_reason LIKE '%dining%' THEN count ELSE 0 END) as indoor_dining_count,
                -- Average weather balk probability for visitors at this location
                AVG(weather_balk_probability) as avg_weather_sensitivity,
                -- Include the attraction stats
                most_people_riding_attraction,
                most_people_riding_count,
                most_people_waiting_attraction,
                most_people_waiting_count,
                -- Include weather stats (same for all rows in a park at a given timestamp)
                CLOUD_COVER_PERC_TOTAL,
                HUMIDITY_RELATIVE,
                INDEX_ACCULUMEN_BRIGHTNESS,
                INDEX_UV,
                MINUTES_OF_SUN,
                PRECIPITATION_INTENSITY,
                PRECIPITATION_LWE,
                PRECIPITATION_PROBABILITY,
                TEMPERATURE,
                TEMPERATURE_REALFEEL,
                TEMPERATURE_REALFEEL_SHADE,
                THUNDERSTORM_PROBABILITY,
                VISIBILITY,
                WIND_GUST,
                WIND_SPEED
            FROM aggregated_data
            GROUP BY `timestamp`, latitude, longitude, most_people_riding_attraction, most_people_riding_count,
                     most_people_waiting_attraction, most_people_waiting_count,
                     CLOUD_COVER_PERC_TOTAL, HUMIDITY_RELATIVE, INDEX_ACCULUMEN_BRIGHTNESS, INDEX_UV,
                     MINUTES_OF_SUN, PRECIPITATION_INTENSITY, PRECIPITATION_LWE, PRECIPITATION_PROBABILITY,
                     TEMPERATURE, TEMPERATURE_REALFEEL, TEMPERATURE_REALFEEL_SHADE, THUNDERSTORM_PROBABILITY,
                     VISIBILITY, WIND_GUST, WIND_SPEED
        """
        # logger.info(
        #     f"Executing query for date: {target_date}, park: {park_id}, time: {time_str or 'all'}"
        # )
        # logger.info(f"Query: {query_str}")
        all_data = query(query_str)
        # logger.info(
        #     f"Fetched {len(all_data)} rows of data for date {target_date}, park {park_id}"
        # )
        if not all_data:
            logger.warning("No data returned from query")
        else:
            # logger.info(f"Sample data point: {all_data[0]}")
            # Debug weather data specifically
            if all_data[0]:
                weather_debug = {
                    "TEMPERATURE": all_data[0].get("TEMPERATURE"),
                    "TEMPERATURE_REALFEEL": all_data[0].get("TEMPERATURE_REALFEEL"),
                    "HUMIDITY_RELATIVE": all_data[0].get("HUMIDITY_RELATIVE"),
                    "PRECIPITATION_PROBABILITY": all_data[0].get(
                        "PRECIPITATION_PROBABILITY"
                    ),
                    "WIND_SPEED": all_data[0].get("WIND_SPEED"),
                    "INDEX_UV": all_data[0].get("INDEX_UV"),
                }
                # logger.info(f"Weather data debug: {weather_debug}")
        return all_data

    @classmethod
    def get_weather_impact_summary(
        cls, target_date: str, park_id: str = "DL"
    ) -> Dict[str, Any]:
        """
        Get a summary of weather impact on visitor behavior for a specific date and park.

        Args:
            target_date: Date string in format "YYYY-MM-DD"
            park_id: Park ID to filter by (defaults to "DL" for Disneyland)

        Returns:
            Dictionary containing weather impact statistics
        """
        catalog = os.getenv("DATABRICKS_CATALOG", "shared")
        schema = os.getenv("DATABRICKS_SCHEMA", "live_experiences")
        movement_table = os.getenv("MOVEMENT_AGG_TABLE", "movement_5min_agg")

        query_str = f"""
            SELECT
                COUNT(DISTINCT visitor_id) as total_visitors,
                SUM(CASE WHEN reroute_reason IS NOT NULL THEN 1 ELSE 0 END) as total_reroutes,
                SUM(CASE WHEN reroute_reason LIKE '%shelter%' THEN 1 ELSE 0 END) as shelter_seeking_events,
                SUM(CASE WHEN reroute_reason LIKE '%dining%' THEN 1 ELSE 0 END) as indoor_dining_events,
                AVG(PRECIPITATION_PROBABILITY) as avg_precipitation_prob,
                AVG(TEMPERATURE) as avg_temperature,
                MAX(PRECIPITATION_PROBABILITY) as max_precipitation_prob
            FROM {catalog}.{schema}.{movement_table}
            WHERE DATE(base_date) = '{target_date}'
            AND park_id = '{park_id}'
        """

        # logger.info(
        #     f"Executing weather impact query for date: {target_date}, park: {park_id}"
        # )
        results = query(query_str)
        return results[0] if results else {}

    @classmethod
    def get_restaurant_financials(
        cls,
        target_date: str,
        time_str: str,
        park_id: str = "DL",
        avg_spend_per_visit: str = "43.57",
    ) -> Dict[str, Any]:
        """
        Get restaurant financial data including revenue from dining and weather rerouting impact.

        Args:
            target_date: Date string in format "YYYY-MM-DD"
            time_str: Time string in format "HH:MM:SS"
            park_id: Park ID to filter by (defaults to "DL" for Disneyland)
            avg_spend_per_visit: Average spend per restaurant visitor (defaults to "43.57")

        Returns:
            Dictionary containing financial metrics
        """
        catalog = os.getenv("DATABRICKS_CATALOG", "shared")
        schema = os.getenv("DATABRICKS_SCHEMA", "live_experiences")
        movement_log_table = os.getenv("MOVEMENT_LOG_TABLE", "movement_log")

        query_str = f"""
            WITH park_visitors AS (
                SELECT DISTINCT
                    ml.visitor_id
                FROM {catalog}.{schema}.{movement_log_table} ml
                WHERE DATE(ml.base_date) = '{target_date}'
                AND ml.arrival_time >= TIMESTAMP('{target_date} 00:00:00')
                AND ml.arrival_time <= TIMESTAMP('{target_date} {time_str}')
                AND ml.park_id = '{park_id}'
            ),
            restaurant_visits AS (
                SELECT
                    ml.visitor_id,
                    ml.attraction_id,
                    ml.arrival_time,
                    ml.reroute_reason,
                    a.name as attraction_name,
                    a.entity_type
                FROM {catalog}.{schema}.{movement_log_table} ml
                JOIN {catalog}.{schema}.attraction a ON ml.attraction_id = a.id
                WHERE DATE(ml.base_date) = '{target_date}'
                AND ml.arrival_time >= TIMESTAMP('{target_date} 00:00:00')
                AND ml.arrival_time <= TIMESTAMP('{target_date} {time_str}')
                AND a.entity_type = 'RESTAURANT'
                AND a.park_id = '{park_id}'
            ),
            park_info AS (
                SELECT ticket_price
                FROM {catalog}.{schema}.parks
                WHERE park_id = '{park_id}'
            ),
            financial_summary AS (
                SELECT
                    (SELECT COUNT(*) FROM park_visitors) as total_park_visitors,
                    COUNT(DISTINCT visitor_id) as total_restaurant_visitors,
                    COUNT(*) as total_restaurant_visits,
                    SUM(CASE WHEN reroute_reason IS NOT NULL THEN 1 ELSE 0 END) as weather_rerouted_visits,
                    COUNT(DISTINCT CASE WHEN reroute_reason IS NOT NULL THEN visitor_id END) as weather_rerouted_visitors,
                    SUM(CASE WHEN reroute_reason LIKE '%shelter%' THEN 1 ELSE 0 END) as shelter_seeking_visits,
                    SUM(CASE WHEN reroute_reason LIKE '%dining%' THEN 1 ELSE 0 END) as indoor_dining_visits
                FROM restaurant_visits
            )
            SELECT
                total_park_visitors,
                total_restaurant_visitors,
                total_restaurant_visits,
                weather_rerouted_visitors,
                weather_rerouted_visits,
                shelter_seeking_visits,
                indoor_dining_visits,
                ROUND(total_park_visitors * (SELECT ticket_price FROM park_info), 2) as total_ticket_revenue,
                ROUND(total_restaurant_visitors * {avg_spend_per_visit}, 2) as total_restaurant_revenue,
                ROUND(weather_rerouted_visitors * {avg_spend_per_visit}, 2) as weather_driven_revenue,
                ROUND((weather_rerouted_visitors * 1.0 / NULLIF(total_restaurant_visitors, 0)) * 100, 1) as weather_revenue_percentage
            FROM financial_summary
        """

        # logger.info(
        #     f"Executing restaurant financials query for date: {target_date}, time: {time_str}, park: {park_id}, avg_spend: ${avg_spend_per_visit}"
        # )
        logger.info(f"Query: {query_str}")
        results = query(query_str)

        if results and len(results) > 0:
            return results[0]
        else:
            # Return default values if no data
            return {
                "total_park_visitors": 0,
                "total_restaurant_visitors": 0,
                "total_restaurant_visits": 0,
                "weather_rerouted_visitors": 0,
                "weather_rerouted_visits": 0,
                "shelter_seeking_visits": 0,
                "indoor_dining_visits": 0,
                "total_ticket_revenue": 0.0,
                "total_restaurant_revenue": 0.0,
                "weather_driven_revenue": 0.0,
                "weather_revenue_percentage": 0.0,
            }

    @classmethod
    def get_reroute_patterns(
        cls, target_date: str, park_id: str = "DL"
    ) -> List[Dict[str, Any]]:
        """
        Get detailed reroute patterns showing how weather affects visitor behavior.

        Args:
            target_date: Date string in format "YYYY-MM-DD"
            park_id: Park ID to filter by (defaults to "DL" for Disneyland)

        Returns:
            List of dictionaries containing hourly reroute patterns
        """
        catalog = os.getenv("DATABRICKS_CATALOG", "shared")
        schema = os.getenv("DATABRICKS_SCHEMA", "live_experiences")
        movement_table = os.getenv("MOVEMENT_AGG_TABLE", "movement_5min_agg")

        query_str = f"""
            SELECT
                HOUR(ts) as hour,
                reroute_reason,
                COUNT(DISTINCT visitor_id) as affected_visitors,
                COUNT(*) as reroute_events,
                AVG(PRECIPITATION_PROBABILITY) as avg_precip_prob,
                AVG(TEMPERATURE) as avg_temp
            FROM {catalog}.{schema}.{movement_table}
            WHERE DATE(base_date) = '{target_date}'
            AND park_id = '{park_id}'
            AND reroute_reason IS NOT NULL
            GROUP BY HOUR(ts), reroute_reason
            ORDER BY hour, reroute_events DESC
        """

        # logger.info(
        #     f"Executing reroute patterns query for date: {target_date}, park: {park_id}"
        # )
        results = query(query_str)
        return results

    @classmethod
    def get_lowest_wait_times(cls, park_id: str = "DL") -> List[Dict[str, Any]]:
        """
        Get attractions with the lowest wait times for a specific park.

        Args:
            park_id: Park ID to filter by (defaults to "DL" for Disneyland)

        Returns:
            List of dictionaries containing attraction names and their wait times
        """
        catalog = os.getenv("DATABRICKS_CATALOG", "shared")
        schema = os.getenv("DATABRICKS_SCHEMA", "live_experiences")

        query_str = f"""
            SELECT
                name,
                avg_wait_time,
                entity_type
            FROM {catalog}.{schema}.attraction
            WHERE park_id LIKE '%{park_id}%'
            AND avg_wait_time IN (
                SELECT avg_wait_time
                FROM {catalog}.{schema}.attraction
                WHERE park_id LIKE '%{park_id}%'
                ORDER BY avg_wait_time
                LIMIT 3
            )
            ORDER BY avg_wait_time
        """
        # logger.info(f"Executing lowest wait times query for park: {park_id}")
        results = query(query_str)
        return results

    @classmethod
    def get_most_popular_attractions(
        cls, target_date: str, time_str: str, park_id: str = "DL"
    ) -> List[Dict[str, Any]]:
        """
        Get the most popular attractions for a specific date and park.

        Args:
            target_date: Date string in format "YYYY-MM-DD"
            time_str: Time string in format "HH:MM:SS"
            park_id: Park ID to filter by (defaults to "DL" for Disneyland)

        Returns:
            List of dictionaries containing attraction names and visitor counts
        """
        target_date_str = target_date

        catalog = os.getenv("DATABRICKS_CATALOG", "shared")
        schema = os.getenv("DATABRICKS_SCHEMA", "live_experiences")

        # Use movement_log table
        movement_log_table = os.getenv("MOVEMENT_LOG_TABLE", "movement_log")

        query_str = f"""
            SELECT
                a.attraction_id,
                b.name,
                COUNT(DISTINCT a.visitor_id) AS cnt,
                -- Include weather reroute statistics
                SUM(CASE WHEN a.reroute_reason IS NOT NULL THEN 1 ELSE 0 END) as weather_influenced_visits,
                SUM(CASE WHEN a.reroute_reason LIKE '%shelter%' THEN 1 ELSE 0 END) as shelter_seeking_visits
            FROM {catalog}.{schema}.{movement_log_table} a
            JOIN {catalog}.{schema}.attraction b
            ON a.attraction_id=b.id
            WHERE b.park_id LIKE '%{park_id}%'
            AND b.name NOT LIKE '%Main Gates%'
            AND DATE(a.base_date) = '{target_date_str}'
            AND a.arrival_time <= '{target_date_str}' + INTERVAL '{time_str}' HOUR TO SECOND
            GROUP BY a.attraction_id, b.name
            ORDER BY cnt DESC
            LIMIT 3
        """
        # logger.info(
        #     f"Executing popular attractions query for date: {target_date}, time: {time_str}, park: {park_id}"
        # )
        results = query(query_str)
        return results

    @classmethod
    def get_current_wait_lines(
        cls, target_date: str, time_str: str, park_id: str = "DL"
    ) -> List[Dict[str, Any]]:
        """
        Get attractions with the most people currently waiting in line.

        Args:
            target_date: Date string in format "YYYY-MM-DD"
            time_str: Time string in format "HH:MM:SS"
            park_id: Park ID to filter by (defaults to "DL" for Disneyland)

        Returns:
            List of dictionaries containing attraction names and number of people waiting
        """
        target_date_str = target_date

        catalog = os.getenv("DATABRICKS_CATALOG", "shared")
        schema = os.getenv("DATABRICKS_SCHEMA", "live_experiences")

        # Use the new movement_5min_agg table
        movement_table = os.getenv("MOVEMENT_AGG_TABLE", "movement_5min_agg")

        query_str = f"""
            WITH full AS (
                SELECT
                    b.name,
                    b.id,
                    COUNT(DISTINCT a.visitor_id) AS cnt,
                    -- Check if this is a restaurant experiencing weather-driven demand
                    b.entity_type,
                    SUM(CASE WHEN a.reroute_reason IS NOT NULL THEN 1 ELSE 0 END) as weather_influenced_waiters
                FROM {catalog}.{schema}.{movement_table} a
                INNER JOIN {catalog}.{schema}.attraction b
                ON a.latitude = b.latitude
                AND a.longitude = b.longitude
                WHERE a.park_id = '{park_id}'
                AND state = 'WAITING'
                AND DATE(a.base_date) = '{target_date_str}'
                AND HOUR(a.ts) = {time_str.split(':')[0]}
                AND MINUTE(a.ts) = {time_str.split(':')[1]}
                GROUP BY b.name, b.id, b.entity_type
                ORDER BY cnt DESC
                LIMIT 3
            )
            SELECT
                name,
                cnt AS num_wait,
                entity_type,
                weather_influenced_waiters
            FROM full
        """
        # logger.info(
        #     f"Executing current wait lines query for date: {target_date}, time: {time_str}, park: {park_id}"
        # )
        results = query(query_str)
        return results

    @classmethod
    def get_staff_planning(
        cls, target_date: str, time_str: str, park_id: str = "DL"
    ) -> Dict[str, Any]:
        """
        Get staff planning data with quadrant-based visitor aggregation.

        Args:
            target_date: Date string in format "YYYY-MM-DD"
            time_str: Time string in format "HH:MM:SS"
            park_id: Park ID to filter by (defaults to "DL" for Disneyland)

        Returns:
            Dictionary containing staff planning data by quadrants
        """
        catalog = os.getenv("DATABRICKS_CATALOG", "shared")
        schema = os.getenv("DATABRICKS_SCHEMA", "live_experiences")
        movement_table = os.getenv("MOVEMENT_AGG_TABLE", "movement_5min_agg")

        # First get park bounds
        park_query = f"""
            SELECT bounds_sw_lat, bounds_sw_lng, bounds_ne_lat, bounds_ne_lng
            FROM {catalog}.{schema}.parks
            WHERE park_id = '{park_id}'
        """

        park_bounds = query(park_query)
        if not park_bounds:
            return {"error": "Park bounds not found"}

        bounds = park_bounds[0]
        sw_lat, sw_lng, ne_lat, ne_lng = (
            bounds["bounds_sw_lat"],
            bounds["bounds_sw_lng"],
            bounds["bounds_ne_lat"],
            bounds["bounds_ne_lng"],
        )

        # Calculate center point
        center_lat = (sw_lat + ne_lat) / 2
        center_lng = (sw_lng + ne_lng) / 2

        # Define quadrant boundaries
        nw_lat, nw_lng = ne_lat, sw_lng
        se_lat, se_lng = sw_lat, ne_lng

        query_str = f"""
            WITH aggregated_data AS (
                SELECT
                    latitude,
                    longitude,
                    COUNT(*) as count
                FROM {catalog}.{schema}.{movement_table} ma
                WHERE DATE(ma.base_date) = '{target_date}'
                AND ma.park_id = '{park_id}'
                AND HOUR(ma.ts) = {time_str.split(':')[0]}
                AND MINUTE(ma.ts) = {time_str.split(':')[1]}
                GROUP BY latitude, longitude
            ),
            quadrant_data AS (
                SELECT
                    CASE
                        WHEN latitude >= {center_lat} AND longitude < {center_lng} THEN 'NW'
                        WHEN latitude >= {center_lat} AND longitude >= {center_lng} THEN 'NE'
                        WHEN latitude < {center_lat} AND longitude < {center_lng} THEN 'SW'
                        WHEN latitude < {center_lat} AND longitude >= {center_lng} THEN 'SE'
                        ELSE 'UNKNOWN'
                    END as quadrant,
                    latitude,
                    longitude,
                    SUM(count) as visitor_count,
                    AVG(count) as avg_visitors_per_point
                FROM aggregated_data
                GROUP BY latitude, longitude
            ),
            quadrant_summary AS (
                SELECT
                    quadrant,
                    SUM(visitor_count) as total_visitors,
                    COUNT(*) as data_points,
                    AVG(avg_visitors_per_point) as avg_density,
                    -- Calculate center point for each quadrant
                    AVG(latitude) as center_lat,
                    AVG(longitude) as center_lng
                FROM quadrant_data
                WHERE quadrant != 'UNKNOWN'
                GROUP BY quadrant
            )
            SELECT
                quadrant,
                total_visitors,
                data_points,
                avg_density,
                center_lat,
                center_lng,
                -- Staff recommendation based on visitor density
                CASE
                    WHEN total_visitors > 500 THEN 'HIGH'
                    WHEN total_visitors > 200 THEN 'MEDIUM'
                    WHEN total_visitors > 50 THEN 'LOW'
                    WHEN total_visitors > 0 THEN 'VERY_LOW'
                    ELSE 'NO_DATA'
                END as staff_level,
                -- Trash alert threshold (visitors per data point > 10)
                CASE WHEN avg_density > 10 THEN 1 ELSE 0 END as needs_trash_service
            FROM quadrant_summary
            ORDER BY total_visitors DESC
        """

        results = query(query_str)

        # Format results for easier consumption
        quadrants = {}
        for row in results:
            quadrants[row["quadrant"]] = {
                "visitors": int(row["total_visitors"] or 0),
                "density": float(row["avg_density"] or 0),
                "staff_level": row["staff_level"],
                "needs_trash_service": bool(row["needs_trash_service"]),
                "center_lat": float(row["center_lat"] or 0),
                "center_lng": float(row["center_lng"] or 0),
            }

        # Add park bounds to the response
        return {
            "park_bounds": {
                "sw_lat": float(sw_lat),
                "sw_lng": float(sw_lng),
                "ne_lat": float(ne_lat),
                "ne_lng": float(ne_lng),
                "nw_lat": float(nw_lat),
                "nw_lng": float(nw_lng),
                "se_lat": float(se_lat),
                "se_lng": float(se_lng),
            },
            "quadrants": quadrants,
            "total_visitors": sum(q["visitors"] for q in quadrants.values()),
            "trash_alert_quadrants": [
                q for q, data in quadrants.items() if data["needs_trash_service"]
            ],
        }

    @classmethod
    def get_optimized_staffing(
        cls, target_date: str, time_str: str, park_id: str = "DL"
    ) -> Dict[str, Any]:
        """
        Calculate optimal sanitation staff allocation to prevent trash alerts.

        Args:
            target_date: Date string in format "YYYY-MM-DD"
            time_str: Time string in format "HH:MM:SS"
            park_id: Park ID to filter by (defaults to "DL" for Disneyland)

        Returns:
            Dictionary containing optimized staffing by quadrant
        """
        catalog = os.getenv("DATABRICKS_CATALOG", "shared")
        schema = os.getenv("DATABRICKS_SCHEMA", "live_experiences")
        movement_table = os.getenv("MOVEMENT_AGG_TABLE", "movement_5min_agg")

        # First get park bounds
        park_query = f"""
            SELECT bounds_sw_lat, bounds_sw_lng, bounds_ne_lat, bounds_ne_lng
            FROM {catalog}.{schema}.parks
            WHERE park_id = '{park_id}'
        """

        park_bounds = query(park_query)
        if not park_bounds:
            return {"error": "Park bounds not found"}

        bounds = park_bounds[0]
        sw_lat, sw_lng, ne_lat, ne_lng = (
            bounds["bounds_sw_lat"],
            bounds["bounds_sw_lng"],
            bounds["bounds_ne_lat"],
            bounds["bounds_ne_lng"],
        )

        # Calculate center point
        center_lat = (sw_lat + ne_lat) / 2
        center_lng = (sw_lng + ne_lng) / 2

        # Define quadrant boundaries
        nw_lat, nw_lng = ne_lat, sw_lng
        se_lat, se_lng = sw_lat, ne_lng

        # Get current hour for hourly staff calculation
        current_hour = int(time_str.split(":")[0])

        # Calculate HOURLY staff requirement (find max visitors in any 5-min window within the ENTIRE hour)
        # This gives us ONE number for the whole hour, not per 5-minute interval
        hourly_staff_query = f"""
            WITH all_hourly_data AS (
                -- Get ALL visitor positions for the entire hour (not just current 5-min window)
                SELECT
                    COUNT(DISTINCT ma.visitor_id) as total_hourly_visitors
                FROM {catalog}.{schema}.{movement_table} ma
                WHERE DATE(ma.base_date) = '{target_date}'
                AND ma.park_id = '{park_id}'
                AND HOUR(ma.ts) = {current_hour}
            ),
            peak_5min_window AS (
                -- Find the peak 5-minute window within the hour
                SELECT
                    FLOOR(MINUTE(ma.ts) / 5) * 5 as five_min_window,
                    COUNT(DISTINCT ma.visitor_id) as visitors_in_window
                FROM {catalog}.{schema}.{movement_table} ma
                WHERE DATE(ma.base_date) = '{target_date}'
                AND ma.park_id = '{park_id}'
                AND HOUR(ma.ts) = {current_hour}
                GROUP BY FLOOR(MINUTE(ma.ts) / 5)
            )
            SELECT
                ahd.total_hourly_visitors,
                MAX(p5w.visitors_in_window) as max_visitors_in_any_5min_window,
                CEIL(MAX(p5w.visitors_in_window) / 70.0) + 3 as hourly_staff_needed
            FROM all_hourly_data ahd
            CROSS JOIN peak_5min_window p5w
            GROUP BY ahd.total_hourly_visitors
        """

        # Get hourly staff requirement (this is the ONLY API call needed per hour)
        hourly_results = query(hourly_staff_query)
        if not hourly_results:
            return {"error": "No visitor data available for the specified hour"}

        hourly_data = hourly_results[0]
        total_hourly_visitors = int(hourly_data["total_hourly_visitors"] or 0)
        max_visitors_in_hour = int(hourly_data["max_visitors_in_any_5min_window"] or 0)
        hourly_staff_needed = int(hourly_data["hourly_staff_needed"] or 1)

        # For hourly optimization, backend only provides the TOTAL staff needed for the hour
        # Frontend will handle redistributing this total across quadrants every 5 minutes
        # based on current visitor distribution
        optimized_staffing = {
            "NW": max(1, hourly_staff_needed // 4),  # Default even distribution
            "NE": max(1, hourly_staff_needed // 4),
            "SW": max(1, hourly_staff_needed // 4),
            "SE": max(1, hourly_staff_needed // 4),
        }

        # Handle remainder by adding to NW quadrant
        remainder = hourly_staff_needed % 4
        if remainder > 0:
            optimized_staffing["NW"] += remainder

        # Create quadrants object in the format expected by frontend functions
        # For hourly optimization, we use placeholder data since frontend handles redistribution
        quadrants = {}
        for quadrant in ["NW", "NE", "SW", "SE"]:
            # Calculate center coordinates for each quadrant (approximate)
            if quadrant == "NW":
                center_lat = (ne_lat + center_lat) / 2
                center_lng = (sw_lng + center_lng) / 2
            elif quadrant == "NE":
                center_lat = (ne_lat + center_lat) / 2
                center_lng = (center_lng + ne_lng) / 2
            elif quadrant == "SW":
                center_lat = (center_lat + sw_lat) / 2
                center_lng = (sw_lng + center_lng) / 2
            elif quadrant == "SE":
                center_lat = (center_lat + sw_lat) / 2
                center_lng = (center_lng + ne_lng) / 2
            else:
                center_lat = center_lat
                center_lng = center_lng

            # Use placeholder visitor data for UI compatibility
            # Frontend will update this with real-time data
            quadrants[quadrant] = {
                "visitors": total_hourly_visitors // 4,  # Placeholder
                "density": (
                    total_hourly_visitors / 40 if total_hourly_visitors > 0 else 0
                ),
                "needs_trash_service": False,  # Frontend will calculate this
                "center_lat": center_lat,
                "center_lng": center_lng,
            }

        return {
            "optimized_staffing": optimized_staffing,
            "total_staff_needed": hourly_staff_needed,
            "max_staff_requirement": hourly_staff_needed,
            "total_hourly_visitors": total_hourly_visitors,
            "max_visitors_in_any_5min_window": max_visitors_in_hour,
            "current_hour": current_hour,
            "quadrants": quadrants,  # Add quadrants object for frontend compatibility
            "trash_alert_quadrants": [],  # Frontend handles trash alerts dynamically
            "staffing_notes": f"HOURLY OPTIMIZATION: {hourly_staff_needed} total staff needed for hour {current_hour} (based on peak 5-min window: {max_visitors_in_hour} visitors). Frontend redistributes this total across quadrants every 5 minutes.",
            "optimization_criteria": "Backend calculates ONE staffing number for entire hour. Frontend handles quadrant redistribution based on real-time visitor data.",
            "hourly_rule_applied": True,
        }


def query(q: str) -> List[Dict[str, Any]]:
    """
    Execute a query and return a list of dictionaries.

    Args:
        q: SQL query string

    Returns:
        List of dictionaries with query results
    """
    connection = DatabricksConnection.get_connection()
    try:
        cursor = connection.cursor()

        # Set timezone to Eastern Daylight Time before executing the query

        # Execute the actual query
        cursor.execute(q)

        # Get column names
        columns = [desc[0] for desc in cursor.description] if cursor.description else []

        # Fetch all rows
        rows = cursor.fetchall()

        # Convert to list of dictionaries
        result_dicts = [dict(zip(columns, row)) for row in rows]

        return result_dicts
    except Exception as e:
        logger.error(f"Error executing query: {str(e)}")
        raise


def credential_provider():
    """
    Create and return a credential provider for Databricks OAuth authentication.
    Uses service principal credentials from environment variables.
    """
    config = Config(
        host=f"https://{server_hostname}",
        client_id=os.getenv("DATABRICKS_CLIENT_ID"),
        client_secret=os.getenv("DATABRICKS_CLIENT_SECRET"),
    )
    return oauth_service_principal(config)


def connect_to_databricks(token: Optional[str] = None) -> Connection:
    """
    Create a new Databricks SQL connection.

    Args:
        token: Optional access token for token-based authentication.
              If not provided, uses OAuth service principal authentication.

    Returns:
        A new Databricks SQL connection
    """
    if token is None:
        return sql.connect(
            server_hostname=server_hostname,
            http_path=http_path,
            credentials_provider=credential_provider,
        )
    return sql.connect(
        server_hostname=server_hostname,
        http_path=http_path,
        access_token=token,
    )
