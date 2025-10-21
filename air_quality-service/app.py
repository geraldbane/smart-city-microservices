from flask import Flask
from flask_restx import Api
from flask_pymongo import PyMongo
import os
from datetime import datetime
from flask import request, jsonify
from flask_restx import Resource
import json
from google.cloud import pubsub_v1
from flask_restx import  fields


app = Flask(__name__)

app.config['MONGO_URI'] = os.getenv("MONGO_URI")
mongo = PyMongo(app)

api = Api(app, title="Air Quality API", description="Air Quality Monitoring Service")

try:
    publisher = pubsub_v1.PublisherClient()
    PROJECT_ID = os.getenv("GOOGLE_CLOUD_PROJECT")
    TOPIC_NAME = os.getenv("TOPIC_NAME")
    topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)
    print(f"PubSub initialized: {topic_path}")
except Exception as e:
    print(f"PubSub initialization failed: {e}")
    publisher = None

def get_air_quality_model(api):
    """Define the air quality model for API documentation"""
    return api.model('AirQuality', {
        'sensor_id': fields.String(required=True),
        'timestamp': fields.String(required=True),
        'location': fields.Raw(required=True),
        'aqi': fields.Integer(required=True),
        'temperature': fields.Float(required=True),
        'humidity': fields.Float(required=True)
    })


def query_by_radius(collection, lat, lng, radius):
    """Query documents within radius"""
    return collection.find({
        "location": {
            "$near": {
                "$geometry": {"type": "Point", "coordinates": [lng, lat]},
                "$maxDistance": radius
            }
        }
    })

air_quality_ns = api.namespace('air-quality', description='Air quality monitoring')
air_quality_model = get_air_quality_model(api)

@air_quality_ns.route('')
class AirQualityList(Resource):
    @air_quality_ns.doc('list_air_quality_data')
    def get(self):
        """Get all air quality data"""
        try:
            data = list(mongo.db.air_quality.find())
            for item in data:
                item["_id"] = str(item["_id"])
                if "timestamp" in item and isinstance(item["timestamp"], datetime):
                    item["timestamp"] = item["timestamp"].isoformat()
            return {"source": "database", "data": data}
        except Exception as e:
            api.abort(500, f"Database error: {str(e)}")

    @air_quality_ns.expect(air_quality_model)
    @air_quality_ns.doc('create_air_quality_data')
    def post(self):
        """Create new air quality data"""
        args = api.payload

        required_fields = ['sensor_id', 'timestamp', 'location', 'aqi', 'temperature', 'humidity']
        for field in required_fields:
            if field not in args:
                api.abort(400, f"Missing required field: {field}")

        try:
            timestamp = datetime.fromisoformat(args['timestamp'])
        except (ValueError, TypeError):
            api.abort(400, "Invalid timestamp format. Use ISO 8601.")

        location = args['location']
        if not isinstance(location, dict) or 'latitude' not in location or 'longitude' not in location:
            api.abort(400, "Location must include 'latitude' and 'longitude'")

        try:
            lat = float(location['latitude'])
            lng = float(location['longitude'])
        except (ValueError, TypeError):
            api.abort(400, "Latitude and Longitude must be numbers")

        geojson_location = {
            "type": "Point",
            "coordinates": [lng, lat]
        }

        document = {
            "sensor_id": args["sensor_id"],
            "timestamp": timestamp,
            "location": geojson_location,
            "aqi": int(args["aqi"]),
            "temperature": float(args["temperature"]),
            "humidity": float(args["humidity"])
        }

        try:
            result = mongo.db.air_quality.insert_one(document)
            document["_id"] = str(result.inserted_id)
            document["timestamp"] = timestamp.isoformat()

            if publisher:
                message_data = json.dumps(document).encode("utf-8")
                publisher.publish(topic_path, data=message_data)
                print(f"Published to PubSub: {document['sensor_id']}")

            return document, 201
        except Exception as e:
            api.abort(500, f"Error saving data: {str(e)}")

@air_quality_ns.route('/query-by-area')
@air_quality_ns.doc(params={
    'lat': 'Latitude of the center point',
    'lng': 'Longitude of the center point', 
    'radius': 'Search radius in meters'
})
class AirQualityQueryByArea(Resource):
    def get(self):
        """Query air quality data by area"""
        lat = request.args.get('lat', type=float)
        lng = request.args.get('lng', type=float)
        radius = request.args.get('radius', default=1000, type=float)

        if lat is None or lng is None:
            api.abort(400, "Missing required parameters: 'lat' and 'lng'")

        try:
            documents = list(query_by_radius(mongo.db.air_quality, lat, lng, radius))
            for doc in documents:
                doc["_id"] = str(doc["_id"])
                if "timestamp" in doc and isinstance(doc["timestamp"], datetime):
                    doc["timestamp"] = doc["timestamp"].isoformat()
            return documents
        except Exception as e:
            api.abort(500, f"Query error: {str(e)}")

try:
    mongo.db.air_quality.create_index([("location", "2dsphere")])
    print("Geospatial index created")
except Exception as e:
    print(f"Index creation warning: {e}")


if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5000))
    print(f"Starting Air Quality Service on port {port}")
    app.run(host='0.0.0.0', port=port, debug=False)
