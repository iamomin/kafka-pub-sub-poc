from flask import Flask, request, jsonify
import json
import logging

from app.kafka.producer import KafkaProducerPOC
from app.utils.logger import Logger

logger = Logger.get_logger()

app = Flask(__name__)
producer = KafkaProducerPOC()


@app.route('/')
def index():
    """Serve a simple HTML form for submitting JSON data."""
    return """
    <!DOCTYPE html>
    <html>
    <head>
        <title>Kafka POC</title>
    </head>
    <body>
        <h1>Kafka POC - Submit Event Log</h1>
        <form action="/produce" method="post">
            <label for="message">JSON Event Data:</label><br>
            <textarea id="message" name="message" rows="20" cols="80">{
  "EventLogID": "11f5ec3a-9189-4bdd-8c97-4693260f4cfe",
  "AlarmIn": null,
  "Altitude": 186,
  "DeviceID": "e467e2a0-144e-41cb-b376-b179015d6fdb",
  "DeviceStatus": "Installed",
  "EventData": null,
  "EventTime": "2026-01-10T15:20:11.5000000Z",
  "EventType": "ADAS",
  "GPSValid": true,
  "Heading": 179.03999328613281,
  "IgnitionOn": true,
  "Latitude": 41.601870333333331,
  "Longitude": -87.853091166666673,
  "MoreInfo": {
    "NativeTitle": "Alert: Collision Warning",
    "ADAS": "FCW",
    "NativeEventType": "frontal-collision",
    "TimeOffset": "-1"
  },
  "RecorderID": "XCC222-EFA-CMCT",
  "RequestID": "",
  "Speed": 41.11069,
  "SpeedLimit": 0,
  "TSPSerialNumber": "",
  "DataURLs": [
    {
      "URL": "/SmartWitness/RecorderService/GetDataFile/66a3e26c-20be-4420-9a55-a59500d00fd8/XCC222-EFA-CMCT/2026/01/10/GPSData/661362d0-841b-4a13-8cbf-85834fb248e4.gpsdata"
    },
    {
      "URL": "/SmartWitness/RecorderService/GetDataFile/66a3e26c-20be-4420-9a55-a59500d00fd8/XCC222-EFA-CMCT/2026/01/10/GSensor/f0913a80-b492-4e03-bad7-6789e9105874.gsdata"
    }
  ],
  "GPSExtraInfo": null,
  "MediaURLs": [
    {
      "URL": "/SmartWitness/RecorderService/GetDataFile/66a3e26c-20be-4420-9a55-a59500d00fd8/XCC222-EFA-CMCT/2026/01/10/JPEG/3fd0bfbd-9179-4be7-862a-8dd0fffd4440.1.jpg"
    },
    {
      "URL": "/SmartWitness/RecorderService/GetDataFile/66a3e26c-20be-4420-9a55-a59500d00fd8/XCC222-EFA-CMCT/2026/01/10/MP4/ca7f5d37-09c2-40c7-ac6e-d355d1dbb890.1.mp4"
    }
  ]
}</textarea><br>
            <input type="submit" value="Submit to Kafka">
        </form>
        <p>POSTs to /produce endpoint. Check logs for consumer output.</p>
    </body>
    </html>
    """


@app.route('/produce', methods=['POST'])
def produce():
    """Endpoint to produce a message to Kafka.

    Accepts JSON payload directly, or form data with 'message' field containing JSON.
    Only processes messages where MediaURLs is not null and has length > 0.
    """
    try:
        if request.is_json:
            data = request.get_json()
        else:
            # Assume form data with 'message' field
            json_str = request.form.get('message')
            if not json_str:
                return jsonify({"error": "Missing 'message' in form data"}), 400
            data = json.loads(json_str)

        if not data:
            return jsonify({"error": "Invalid JSON payload"}), 400

        producer.send_message(data)
        return jsonify({"status": "Message sent", "topic": producer.config.topic}), 200
    except Exception as e:
        logger.exception("Error producing message")
        return jsonify({"error": str(e)}), 500


@app.route('/health', methods=['GET'])
def health():
    return jsonify({"status": "OK"}), 200


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True)