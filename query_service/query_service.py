from flask import Flask, request, jsonify
from flask_restx import Api, Resource, Namespace
from pymongo import MongoClient
import os
from datetime import datetime
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = Flask(__name__)
app.config['MONGO_URI'] = os.getenv("MONGO_URI")
try:
    client = MongoClient(app.config['MONGO_URI'], serverSelectionTimeoutMS=5000)
    client.server_info()  
    logger.info("Connected to MongoDB successfully")
except Exception as e:
    logger.error(f"Failed to connect to MongoDB: {str(e)}")
    raise

db = client["test"]
area_collection = db["area_monitoring"]

api = Api(app, title="Query Service API", description="CQRS Query Service for Area Monitoring")
area_ns = Namespace('area-monitoring', description='Area Monitoring Query Operations')
api.add_namespace(area_ns)

@area_ns.route('')
class AreaMonitoring(Resource):
    @area_ns.doc(params={
        'lat': 'Latitude of the center point',
        'lng': 'Longitude of the center point',
        'radius': 'Search radius in meters (default: 1000)'
    })
    def get(self):
        lat = request.args.get('lat', type=float)
        lng = request.args.get('lng', type=float)
        radius = request.args.get('radius', 1000, type=float)

        if lat is None or lng is None:
            api.abort(400, "Missing required parameters: 'lat' and 'lng'")

        try:
            logger.info(f"Querying data for lat={lat}, lng={lng}, radius={radius}")
            data = list(area_collection.find({
                "location": {
                    "$near": {
                        "$geometry": {"type": "Point", "coordinates": [lng, lat]},
                        "$maxDistance": radius
                    }
                }
            }))

            traffic_count = 0
            total_vehicle_count = 0
            total_speed = 0
            total_congestion = 0

            for item in data:
                if "monitoring_data" in item:
                    md = item["monitoring_data"]
                    if md.get("average_vehicle_count", 0) > 0: 
                        traffic_count += 1
                        total_vehicle_count += md.get("average_vehicle_count", 0)
                        total_speed += md.get("average_speed", 0)
                        total_congestion += md.get("average_congestion_level", 0)

            avg_vehicle_count = total_vehicle_count / traffic_count if traffic_count else 0
            avg_speed = total_speed / traffic_count if traffic_count else 0
            avg_congestion = total_congestion / traffic_count if traffic_count else 0

            return {
                "summary": {
                    "average_vehicle_count": round(avg_vehicle_count, 2),
                    "average_speed": round(avg_speed, 2),
                    "average_congestion_level": round(avg_congestion, 2)
                },
                "traffic_data": data,
                "air_quality_data": [] 
            }

        except Exception as e:
            logger.error(f"Error during query processing: {str(e)}")
            api.abort(500, "Internal server error")

if __name__ == "__main__":
    port = int(os.getenv("PORT", 5001))
    app.run(host="0.0.0.0", port=port)