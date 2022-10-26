#!/bin/bash
echo --------------------------------- Applying Migration Files -------------------------------------------
python app.py db upgrade

echo --------------------------------- Starting ADP REST API Application ----------------------------------
python app.py runserver
