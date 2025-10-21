def create_geo_point(lng, lat):
    return {
        "type": "Point",
        "coordinates": [lng, lat]
    }