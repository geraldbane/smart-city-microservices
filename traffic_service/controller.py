from flask_restx import Namespace, Resource, fields
from pymongo import MongoClient
from flask import request
import json
import os

traffic_light_ns = Namespace('traffic_light', description='Traffic Light Control')

MONGO_URI = os.getenv("MONGO_URI")
client = MongoClient(MONGO_URI)
db = client["test"]
light_collection = db["traffic_lights"]

traffic_light_model = traffic_light_ns.model('TrafficLightState', {
    'light_id': fields.String(required=True, description='Traffic light ID'),
    'state': fields.String(required=True, description='State: red, green, or yellow')
})

@traffic_light_ns.route('/<string:light_id>')
class TrafficLight(Resource):
    @traffic_light_ns.expect(traffic_light_model)
    @traffic_light_ns.doc('update_traffic_light')
    def post(self, light_id):
        data = traffic_light_ns.payload
        state = data.get('state')
        if state not in ["red", "green", "yellow"]:
            traffic_light_ns.abort(400, "Invalid state. Use 'red', 'green', or 'yellow'.")
        
        light_collection.update_one(
            {"light_id": light_id},
            {"$set": {"state": state}},
            upsert=True
        )
        return {"light_id": light_id, "state": state}, 200

@traffic_light_ns.route('/pubsub/push')
class PubSubPush(Resource):
    @traffic_light_ns.doc('receive_pubsub_push')
    def post(self):
        try:
            envelope = request.get_json()
            if not envelope:
                return {"error": "No JSON payload"}, 400
            message = envelope.get('message', {})
            data = message.get('data', '')
            if not data:
                return {"error": "No data in message"}, 400

            import base64
            decoded_data = base64.b64decode(data).decode('utf-8')
            traffic_data = json.loads(decoded_data)

            congestion_level = traffic_data.get("congestion_level", 0)
            light_id = traffic_data.get("sensor_id", "default_light")
            new_state = "red" if congestion_level >= 7 else "green" if congestion_level < 4 else "yellow"
            
            light_collection.update_one(
                {"light_id": light_id},
                {"$set": {"state": new_state}},
                upsert=True
            )
            
            return {"status": "success"}, 200
        except Exception as e:
            print(f"Error processing push message: {e}")
            return {"error": str(e)}, 400
