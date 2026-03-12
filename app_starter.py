from config.logging_config import setup_logging
from flask import Flask, jsonify,request, abort
from config.profile_loader import load_profile_settings
from config.runtime_config import IPV_API_KEY
import logging
import subprocess
import os
import sys

def require_api_key():
    key = request.headers.get("X-API-Key")
    if key != IPV_API_KEY:
        abort(403, "Unauthorized: Invalid API Key")

setup_logging()
app = Flask(__name__)
# List of parameter sets: (excel_path, sheet_name)    
    
@app.route('/trigger-pipeline', methods=['POST'])
def trigger_main_pipeline():
    require_api_key()

    # Run pipeline execution in a separate thread
    subprocess.Popen([
        sys.executable,
        "pipeline_runner.py",
        "--job", "IPV"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=os.environ.copy())

    return jsonify({"status": "success", "message": "Main pipeline executed successfully!"})

@app.route('/trigger-vol-pipeline', methods=['POST'])
def trigger_cmx_pipeline():
    require_api_key()

    # Run pipeline execution in a separate thread
    subprocess.Popen([
        sys.executable,
        "pipeline_runner.py",
        "--job", "COMEX_VOL"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=os.environ.copy())

    return jsonify({"status": "success", "message": "Main pipeline executed successfully!"})

@app.route('/trigger-custom-pipeline', methods=['POST'])
def trigger_custom_pipeline():
    # require_api_key()

    payload = request.get_json(silent=True) or {}
    pipeline_name = payload.get("pipeline_name")
    client_id = payload.get("client_id")

    if not pipeline_name or not client_id:
        return jsonify({"status": "error", "message": "Missing client_id or pipeline_name"}), 400

    resolved_settings = load_profile_settings(client_id=client_id, pipeline_name=pipeline_name)
    runtime_env = os.environ.copy()
    runtime_env.update({str(k): str(v) for k, v in resolved_settings.items()})
    logging.info(
        "Resolved profile settings for client_id=%s pipeline=%s keys=%s",
        client_id,
        pipeline_name,
        sorted(resolved_settings.keys()),
    )

    subprocess.Popen(
        [sys.executable, "pipeline_runner.py", "--job", str(pipeline_name)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=runtime_env,
    )

    return jsonify({"status": "success", "pipeline_name": pipeline_name, "client_id": client_id})

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
