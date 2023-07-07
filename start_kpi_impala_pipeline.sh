#!/bin/bash
echo --------------------------------- Applying Migration Files -------------------------------------------
python app.py db upgrade

echo --------------------------------- Starting KPI IMPALA PIPELINE Application ----------------------------------
python app.py runserver
