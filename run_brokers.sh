#!/bin/bash
python3 broker/broker.py --port 5001 &
python3 broker/broker.py --port 5002 &
python3 broker/broker.py --port 5003 &
wait
