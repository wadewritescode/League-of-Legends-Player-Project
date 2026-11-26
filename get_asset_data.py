import os
from dotenv import load_dotenv
import requests 
import sqlalchemy
import pandas as pd
import numpy as np
import urllib.parse
import json
import datetime as dt
import logging
import click
import time 
import yaml
import sys
from urllib.request import urlretrieve

logger = logging.Logger(__name__)
logger.info('testing logger')
load_dotenv()
headers = {"X-Riot-Token": os.environ['API_KEY']}


# CREATE CUSTOM EXCEPTIONS 
class PipelineError(Exception):
    pass 

class ApiError(PipelineError):
    pass 

class DataCompileError(PipelineError):
    pass

class DataLoadError(PipelineError):
    pass 

class DataValidationError(PipelineError):
    pass 

class DataTransformationError(PipelineError):
    pass 

class DataSaveError(PipelineError):
    pass 


#### WIP!
## get the latest file asset version
version = requests.get("https://ddragon.leagueoflegends.com/api/versions.json").json()[0]
print(version)


# get the assets from the directory 
response = requests.get(f"https://ddragon.leagueoflegends.com/cdn/dragontail-{version}.tgz")
file_Path = os.path.join(os.path.dirname(os.path.abspath(__file__)),"data")

if response.status_code == 200:
    with open(file_Path, 'w') as file:
        file.write(response.content)
    print('File downloaded successfully')
else:
    print('Failed to download file')