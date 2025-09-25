import os
import logging
import datetime
from flask import Flask, render_template, jsonify, request
from databricks_connection import DatabricksConnection
from functools import lru_cache
import sys
from flask_caching import Cache
from dotenv import load_dotenv
from cache import CacheSingleton

load_dotenv()

logging.basicConfig(level=logging.INFO)

app = Flask(__name__)
CacheSingleton.init_cache(app)

# Import and register blueprint after app and cache are created
from routes import parks_bp

app.register_blueprint(parks_bp)


@app.route("/")
def index():
    return render_template("index.html")


if __name__ == "__main__":
    app.run(debug=True, port=8000)
