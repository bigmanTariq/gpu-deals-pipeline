import requests 
import json 
import pandas as pd 

from dotenv import load_dotenv
import os

url = 'https://data360api.worldbank.org/data360/data?DATABASE_ID=WB_WDI&INDICATOR=WB_WDI_SP_POP_TOTL&skip=0'

data = [{}]
def call_api(): 
    parameters = {
        'accept': 'application/json'

        
    }                            
    response = requests.request(method='GET', url=url, params=parameters)
    print(response.status_code)
    data.append(response.json())


call_api()

df = pd.DataFrame(data)
df.to_csv('data.csv')
