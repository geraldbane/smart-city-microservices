def validate_air_quality(data):
    required_fields = ["sensor_id", "timestamp", "location", "aqi", "temperature", "humidity"]
    for field in required_fields:
        if field not in data:
            raise ValueError(f"Missing required field: {field}")
    return True