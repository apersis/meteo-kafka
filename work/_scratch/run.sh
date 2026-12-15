#!/bin/bash
export PYTHONPATH=/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.7-src.zip
cd /home/jovyan/work && python _scratch/runner.py "$@"
