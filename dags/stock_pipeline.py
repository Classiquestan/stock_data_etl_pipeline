# ETL Script

# Import libraries
import requests
import os
from sqlalchemy import create_engine
import pandas as pd
from dotenv import load_dotenv
import logging
import time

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
API_KEY = os.getenv("API_KEY")
DB_USER = os.getenv('DB_USER')
DB_PASSWORD = os.getenv('DB_PASSWORD')
DB_HOST = os.getenv('DB_HOST')
DB_PORT = os.getenv('DB_PORT')
DB_NAME = os.getenv('DB_NAME')


symbols = ['MSFT', 'TSLA', 'GOOGL', 'AMZN']

# # def function for extraction


def api_extraction(symbols):
    # define url endpoint

    all_data = []

    for symbol in symbols:

        try:

            url = f"https://api.twelvedata.com/time_series?apikey={API_KEY}&symbol={symbol}&interval=1min"

    # make a request to the server using api
            response = requests.get(url)
            response.raise_for_status()
            data = response.json()
        
            for record in data['values']:
                record['symbol'] = symbol  # Add the stock symbol to each record

            all_data.extend(data['values'])
            logger.info(f"Extracted data for {symbol}: {len(data['values'])} rows")

        except (requests.exceptions.HTTPError,
               requests.exceptions.ConnectionError,
               requests.exceptions.Timeout,
               requests.exceptions.RequestException
               ) as req_err:
            logger.error(f"Request related error for {symbol}: {req_err}")

        except KeyError:
            logger.error(f"Missing expected key in API response for {symbol}")

        except Exception as e:
            logger.error(f"Unexpected error for {symbol}: {e}")

    logger.info(f"Total records extracted: {len(all_data)}")
    return all_data



# Data Transformation
def transform_data(data, retries=3):
    for attempt in range(retries):
        
        try:
            df = pd.DataFrame(data)

            if df.empty:
                logger.warning("Empty data received")
                return pd.DataFrame()

    # convert data types
            df['datetime'] = pd.to_datetime(df['datetime'])

            df = df.astype({
                'open': 'float',
                'high': 'float',
                'low': 'float',
                'close': 'float',
                'volume': 'int'
            })
            logger.info(f"transformation done: {len(df)} rows")
            return df
    
        except (KeyError, ValueError, TypeError) as e:        
            logger.warning(f"Attempt {attempt + 1} failed: {e}")

            # small wait before retrying
            time.sleep(2 * (attempt + 1))  # exponential backoff

        except Exception as e:       
            logger.error(f"Unexpected error: {e}")
            break
    
    logger.error("Transformation failed after retries")
    return pd.DataFrame()


# Loading
def load(df):
    if df.empty:
        logger.warning("Empty DataFrame. Nothing to load.")
        return

    db_url = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

    engine = create_engine(db_url)

# Load to database
    df.to_sql('stockprice_data', engine, if_exists='append', index=False)
    logger.info(f"Data loaded to database: {len(df)} rows")


# Pipeline Orchestration
def run_pipeline():
    logger.info("pipeline started")
    data = api_extraction(symbols)
    df = transform_data(data)
    load(df)


# Data Validation
def loaded_data_quality_validation():
    try:
        #database connection
        db_url = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
        engine = create_engine(db_url)

        # Read loaded table
        query = "SELECT * FROM stockprice_data"

        df = pd.read_sql( query, engine)

        # check if table is empty
        if df.empty:
            logger.warning("Validation failed: empty table")
            return False
        
        # check if null values
        if df.isnull().sum().sum() > 0:
            logger.warning("Validation failed: null values found")
            return False
        
        # check for duplicate values
        if df.duplicated().sum() > 0:
            logger.warning("Validation failed: dublicate rows exist")
            return False
        
        logger.info(f"Validaion successful: {len(df)} rows verified")
        return True
    
    except Exception as e:
        logger.error(f"Validation error: {e}")
        return False






if __name__ == "__main__":
    run_pipeline()
    loaded_data_quality_validation()
