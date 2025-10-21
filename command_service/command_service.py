from flask import Flask, request, jsonify
from flask_restx import Api, Resource, fields, Namespace
from pymongo import MongoClient
import os
from datetime import datetime
from dateutil import parser
import logging
import json
import base64

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = Flask(__name__)
app.config['MONGO_URI'] = os.getenv("MONGO_URI",)

try:
    client = MongoClient(app.config['MONGO_URI'], serverSelectionTimeoutMS=5000)
    client.server_info() 
    logger.info("Connected to MongoDB successfully")
except Exception as e:
    logger.error(f"Failed to connect to MongoDB: {str(e)}")
    raise

db = client["test"]
area_collection = db["area_monitoring"]

api = Api(app, title="Command Service API", description="CQRS Command Service for Area Monitoring")
area_ns = Namespace('area', description='Area Monitoring Command Operations')
api.add_namespace(area_ns)

def map_to_area_id(lat, lng):
    if 41.3000 <= lat <= 41.3250 and 19.7500 <= lng <= 19.8000:
        return "area_1"  #Western Tirana
    elif 41.3250 < lat <= 41.3500 and 19.8000 <= lng <= 19.8500:
        return "area_2"  #Eastern Tirana
    else:
        return "unknown_area"

area_model = area_ns.model('AreaMonitoring', {
    'area_id': fields.String(required=True),
    'area_name': fields.String(required=True),
    'traffic_level': fields.Integer(required=False),
    'average_speed': fields.Float(required=False),
    'timestamp': fields.String(required=True, description='ISO 8601 format'),
    'latitude': fields.Float(required=False),
    'longitude': fields.Float(required=False),
    'aqi': fields.Integer(required=False),
    'temperature': fields.Float(required=False),
    'humidity': fields.Float(required=False)
})

@area_ns.route('/update')
class AreaUpdate(Resource):
    @area_ns.expect(area_model)
    @area_ns.doc('update_area_monitoring_data')
    def post(self):
        """Manually update area monitoring data"""
        data = area_ns.payload
        logger.info(f"Received payload: {data}")

        required_fields = ['area_id', 'area_name', 'timestamp']
        missing_fields = [field for field in required_fields if field not in data]
        if missing_fields:
            logger.error(f"Missing required fields: {missing_fields}")
            area_ns.abort(400, f"Missing required field(s): {', '.join(missing_fields)}")

        try:
            timestamp = parser.isoparse(data['timestamp'])
            logger.info(f"Parsed timestamp: {timestamp}")
        except ValueError as e:
            logger.error(f"Timestamp parsing error: {str(e)}")
            area_ns.abort(400, f"Invalid timestamp format: {str(e)}. Use ISO 8601 (e.g., '2025-06-15T21:12:00')")

        try:
            longitude = float(data.get('longitude', 19.8000))  #Within Tirana range
            latitude = float(data.get('latitude', 41.3250))  
        except (ValueError, TypeError) as e:
            logger.error(f"Coordinate parsing error: {str(e)}")
            area_ns.abort(400, "Latitude and Longitude must be valid numbers if provided")

        monitoring_data = {
            "average_vehicle_count": data.get("traffic_level", 0),
            "average_speed": data.get("average_speed", 0),
            "average_congestion_level": data.get("traffic_level", 0),
            "aqi": data.get("aqi", 0),
            "temperature": data.get("temperature", 0),  
            "humidity": data.get("humidity", 0)  
        }

        document = {
            "area_id": data["area_id"],
            "area_name": data["area_name"],
            "location": {"type": "Point", "coordinates": [longitude, latitude]},
            "monitoring_data": monitoring_data,
            "timestamp": timestamp
        }

        try:
            result = area_collection.update_one(
                {"area_id": data["area_id"]},
                {"$set": document},
                upsert=True
            )
            logger.info(f"Updated document for area_id {data['area_id']}: {result.modified_count} modified, {result.upserted_id if result.upserted_id else 'no upsert'}")
            document["timestamp"] = document["timestamp"].isoformat()
            return document, 200
        except Exception as e:
            logger.error(f"MongoDB update error: {str(e)}")
            area_ns.abort(500, f"Failed to update document: {str(e)}")

@area_ns.route('/pubsub/push')
class PubSubPush(Resource):
    @area_ns.doc('receive_pubsub_push')
    def post(self):
        try:
            envelope = request.get_json()
            if not envelope:
                logger.error("No JSON payload received")
                return {"error": "No JSON payload"}, 400
            message = envelope.get('message', {})
            data = message.get('data', '')
            if not data:
                logger.error("No data in message")
                return {"error": "No data in message"}, 400

            decoded_data = base64.b64decode(data).decode('utf-8')
            sensor_data = json.loads(decoded_data)
            logger.info(f"Received Pub/Sub message: {sensor_data}")

            lat, lng = None, None
            if 'latitude' in sensor_data and 'longitude' in sensor_data:
                lat = sensor_data['latitude']
                lng = sensor_data['longitude']
            elif 'location' in sensor_data and isinstance(sensor_data['location'], dict):
                location = sensor_data['location']
                coords = location.get('coordinates') or location.get('cordinates')  
                if coords and isinstance(coords, list) and len(coords) == 2:
                    lng, lat = coords  
                elif 'latitude' in location and 'longitude' in location:
                    lat = location['latitude']
                    lng = location['longitude']


            if not lat or not lng:
                logger.error("Missing latitude or longitude in location")
                return {"error": "Missing latitude or longitude"}, 400

            lat = float(lat)
            lng = float(lng)
            area_id = map_to_area_id(lat, lng)
            area_name = f"Area {area_id.split('_')[-1]}"
            logger.info(f"Mapped coordinates ({lat}, {lng}) to area_id: {area_id}")

            existing = area_collection.find_one({"area_id": area_id}) or {
                "area_id": area_id,
                "area_name": area_name,
                "location": {"type": "Point", "coordinates": [lng, lat]},
                "monitoring_data": {
                    "average_vehicle_count": 0,
                    "average_speed": 0,
                    "average_congestion_level": 0,
                    "aqi": 0,
                    "temperature": 0,
                    "humidity": 0
                },
                "timestamp": datetime.now()
            }

            monitoring_data = existing.get("monitoring_data", {
                "average_vehicle_count": 0,
                "average_speed": 0,
                "average_congestion_level": 0,
                "aqi": 0,
                "temperature": 0,
                "humidity": 0
            })

            if 'congestion_level' in sensor_data:  
                monitoring_data["average_vehicle_count"] = sensor_data.get("vehicle_count", 0)
                monitoring_data["average_speed"] = sensor_data.get("average_speed", 0)
                monitoring_data["average_congestion_level"] = sensor_data.get("congestion_level", 0)
            elif 'aqi' in sensor_data: 
                monitoring_data["aqi"] = sensor_data.get("aqi", 0)
                monitoring_data["temperature"] = sensor_data.get("temperature", 0)
                monitoring_data["humidity"] = sensor_data.get("humidity", 0)


            existing.update({
                "area_id": area_id,
                "area_name": area_name,
                "location": {"type": "Point", "coordinates": [lng, lat]},
                "monitoring_data": monitoring_data
            })

            try:
                existing["timestamp"] = parser.isoparse(sensor_data["timestamp"])
            except ValueError as e:
                logger.error(f"Timestamp parsing error: {str(e)}")
                return {"error": f"Invalid timestamp format: {str(e)}"}, 400

            try:
                area_collection.update_one(
                    {"area_id": area_id},
                    {"$set": existing},
                    upsert=True
                )
                logger.info(f"Updated Pub/Sub data for area_id {area_id}")
                return {"status": "success"}, 200
            except Exception as e:
                logger.error(f"MongoDB update error: {str(e)}")
                return {"error": f"Failed to update document: {str(e)}"}, 500
        except Exception as e:
            logger.error(f"Error processing Pub/Sub message: {str(e)}")
            return {"error": str(e)}, 400

try:
    area_collection.create_index([("location", "2dsphere")])
    logger.info("Geospatial index created")
except Exception as e:
    logger.error(f"Index creation error: {str(e)}")

if __name__ == "__main__":
    port = int(os.getenv("PORT", 5000))
    app.run(host="0.0.0.0", port=port)