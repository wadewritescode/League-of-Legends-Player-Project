import os
from pyspark.sql import SparkSession
import pyspark 
import sqlalchemy
from dotenv import load_dotenv
import click
import time
import datetime as dt
import urllib.parse

load_dotenv()
username=os.getenv('DB_USERNAME')
password = os.getenv('SECRET_KEY')
port=os.getenv('DATABASE_URL')
database_name=os.getenv('DATABASE')
schema_name=os.getenv('SCHEMA')
table_name='match_result_data'




sparky = (
    SparkSession.builder
    .master("local[*]")
    .appName("Pig Pen Loader")
    .getOrCreate()
)

print(f"postgresql+psycopg2://{username}:{password}@localhost:{port}/{database_name}")

l = [sparky.read.csv(f"{os.path.join(os.path.dirname(os.path.abspath(__file__)), 'output')}\{file}",inferSchema = True, header=True) for file in os.listdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'output'))]
    
df = l[0]
if len(l) > 1:
    for game_df in l[1::]:
        df = df.union(game_df)
df = df.toPandas()
sparky.stop()

class PipeLineError(Exception):
    pass 
class DatabaseError(PipeLineError):
    pass 
class FileError(PipeLineError):
    pass 
class DataCleanError(PipeLineError):
    pass 

os.environ['TZ'] = 'Melbourne/Australia'

try:
    ### step 1 : create the database if it doesnt exist 
    engine = sqlalchemy.create_engine(f"postgresql+psycopg2://{username}:{password}@localhost:{port}/{database_name}",  isolation_level='AUTOCOMMIT')
    with engine.connect() as conn:
        result = conn.execute(sqlalchemy.text(f"Select 1 from pg_database where datname = '{database_name}'"))
except Exception as e:
    raise DatabaseError

else: 
    if result.fetchone() == None:
        conn.execute(sqlalchemy.text(f'CREATE DATABASE {database_name}'))
    else:
        print('Found the DB')
    
    engine.dispose()
    
    
    
### step 2 : connect with the required database      
engine = sqlalchemy.create_engine(f"postgresql+psycopg2://{username}:{password}@localhost:{port}/{database_name}",  isolation_level='AUTOCOMMIT')
with engine.connect() as conn:
    result = conn.execute(sqlalchemy.text(f"select * from information_schema.schemata s where schema_name = '{schema_name}'"))
    if result.fetchone() == None:
        conn.execute(sqlalchemy.text(f'CREATE SCHEMA {schema_name}'))
        
    else:
        engine.dispose()

### step 3 : load the data in 
try:
    df.to_sql(name=table_name, con=sqlalchemy.create_engine(f"postgresql+psycopg2://{username}:{password}@localhost:{port}/{database_name}", isolation_level='AUTOCOMMIT'), schema=schema_name, if_exists='append', index=False)
    
except:
    raise DatabaseError()
    
else:
    engine.dispose()
    

    
