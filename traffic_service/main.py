from flask import Flask, jsonify
from flask_restx import Api, Resource, fields
from flask_pymongo import PyMongo
from google.cloud import pubsub_v1
from datetime import datetime
from google.oauth2 import service_account
import json
import os
from controller import traffic_light_ns

app = Flask(__name__)
app.config['MONGO_URI'] = os.getenv("MONGO_URI", "mongodb+srv://microservices:b6mfydTzI8LtBom8@microservices-2024.jsawiqj.mongodb.net/azbie-group")
mongo = PyMongo(app)
api = Api(app, title="Traffic Service API", description="Traffic Monitoring and Light Controlling Service")
traffic_ns = api.namespace('traffic', description='Traffic Monitoring')

PROJECT_ID = os.getenv("GOOGLE_CLOUD_PROJECT", "microservices-fshn-2025")
TOPIC_NAME = "azbie_traffic_data"
publisher = pubsub_v1.PublisherClient.from_service_account_file("service-account.json")
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)

def create_geo_point(lng, lat):
    return {
        "type": "Point",
        "coordinates": [lng, lat]
    }

traffic_model = api.model('Traffic', {
    'sensor_id': fields.String(required=True),
    'timestamp': fields.String(required=True, description='ISO 8601 format'),
    'vehicle_count': fields.Integer(required=True),
    'average_speed': fields.Float(required=True),
    'congestion_level': fields.Integer(required=True),
    'latitude': fields.Float(required=True),
    'longitude': fields.Float(required=True)
})

mongo.db.trafficService.create_index([("location", "2dsphere")])

api.add_namespace(traffic_light_ns)

@traffic_ns.route('/')
class TrafficList(Resource):
    @traffic_ns.doc('list_traffic_data')
    def get(self):
        data = list(mongo.db.trafficService.find())
        for item in data:
            item["_id"] = str(item["_id"])
            if "timestamp" in item and isinstance(item["timestamp"], datetime):
                item["timestamp"] = item["timestamp"].isoformat()
        return jsonify({"data": data})

    @traffic_ns.expect(traffic_model)
    @traffic_ns.doc('create_traffic_data')
    def post(self):
        args = api.payload

        required_fields = ["sensor_id", "timestamp", "vehicle_count", "average_speed", "congestion_level", "latitude", "longitude"]
        missing_fields = [field for field in required_fields if field not in args]
        if missing_fields:
            api.abort(400, f"Missing required field(s): {', '.join(missing_fields)}")

        try:
            timestamp = datetime.fromisoformat(args['timestamp'])
        except ValueError:
            api.abort(400, "Timestamp must be in ISO 8601 format")

        document = {
            "sensor_id": args["sensor_id"],
            "timestamp": timestamp,
            "vehicle_count": int(args["vehicle_count"]),
            "average_speed": float(args["average_speed"]),
            "congestion_level": int(args["congestion_level"]),
            "location": create_geo_point(float(args["longitude"]), float(args["latitude"]))
        }

        result = mongo.db.trafficService.insert_one(document)
        if result.inserted_id:
            document["_id"] = str(result.inserted_id)
            document["timestamp"] = timestamp.isoformat()
            message_data = json.dumps(document).encode("utf-8")
            publisher.publish(topic_path, data=message_data)
            return document, 201
        else:
            return {"error": "Failed to insert document"}, 500

@traffic_ns.route('/health')
class Health(Resource):
    def get(self):
        return {"status": "healthy"}

if __name__ == "__main__":
    port = int(os.getenv("PORT", 5000))
    app.run(host="0.0.0.0", port=port)