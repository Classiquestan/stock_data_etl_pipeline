#ETL Script 

# Import libraries
import requests
import os
from sqlalchemy import create_engine
import pandas as pd
from dotenv import load_dotenv
import logging

# set up logging
# 4 leves  - info, warning, error, debug
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler("pipeline.log"),
        logging.StreamHandler()
    ]   
)

logger = logging.getLogger(__name__)

# DB configurations
load_dotenv()
API_KEY=os.getenv("API_KEY")
DB_USER=os.getenv('DB_USER')
DB_PASSWORD=os.getenv('DB_PASSWORD')
DB_HOST=os.getenv('DB_HOST')
DB_PORT=os.getenv('DB_PORT')
DB_NAME=os.getenv('DB_NAME')


symbols = ['MSFT', 'TSLA', 'GOOGL', 'AMZN']

# # def function for extraction
def api_extraction(symbols):
    # define url endpoint

    all_data = []
    
    for symbol in symbols:
        url = f"https://api.twelvedata.com/time_series?apikey={API_KEY}&symbol={symbol}&interval=1min"

    # make a request to the server using api
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()

        for record in data['values']:
            record['symbol'] = symbol # Add the stock symbol to each record
        
        all_data.extend(data['values'])
        logger.info(f"Extracted data for {symbol}: {len(data['values'])} rows")

    logger.info(f"Total records extracted: {len(all_data)}")
    return all_data
            

  

# Data Transformation
def transform_data(data):
        
        df = pd.DataFrame(data)


        # convert data types
        df['datetime'] = pd.to_datetime(df['datetime'])

        df = df.astype({
            'open': 'float',
            'high': 'float',
            'low': 'float',
            'close': 'float',
            'volume': 'int'
        })
        logger.info(f"transform done: {len(df)} rows")
        return df



# Loading
def load(df):
     
    db_url = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

    engine = create_engine(db_url)

#Load to database
    df.to_sql('stockprices_data', engine, if_exists='append', index=False)
    logger.info(f"Data loaded to database: {len(df)} rows")

    
# Pipeline Orchestration
def run_pipeline():
     logger.info("pipeline started")
     data = api_extraction(symbols)
     df = transform_data(data)
     load(df)

if __name__ == "__main__":
     run_pipeline()
