#!/bin/bash
echo --------------------------------- Applying Migration Files -------------------------------------------
python app.py db upgrade

echo --------------------------------- Starting KPI REST API Application ----------------------------------
python app.py runserver
