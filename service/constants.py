from decouple import config

API_KEY = config('API_KEY')
APP_USER = config('APP_USER')
PWD = config('PWD')
TOKEN = config('TOKEN')
DB_NAME = config('DB_NAME')
DB_USER = config('DB_USER')
DB_PASSWORD = config('DB_PASSWORD')
DB_HOST = config('DB_HOST')
DB_PORT = config('DB_PORT')


equity_stocks_url = "https://archives.nseindia.com/content/equities/EQUITY_L.csv"
equity_stocks_req_headers = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/"
}


index_yfinance_symbols = {
    "NIFTYPVTBANK": "NIFTYPVTBANK.NS",
    "NIFTYPSUBANK": "^CNXPSUBANK",
    "NIFTYOILANDGAS": "NIFTY_OIL_AND_GAS.NS",
    "NIFTYMIDCAP50": "^NSEMDCP50",
    "NIFTYMETAL": "^CNXMETAL",
    "NIFTYMEDIA": "^CNXMEDIA",
    "NIFTYHEALTHCARE": "NIFTY_HEALTHCARE.NS",
    "NIFTYGROWSECT15": "NI15.NS",
    "NIFTYFMCG": "^CNXFMCG",
    "NIFTYFINSERVICE": "NIFTY_FIN_SERVICE.NS",
    "NIFTYCPSE": "NIFTY_CPSE.NS",
    "NIFTYCONSURDURBL": "NIFTY_CONSR_DURBL.NS",
    "NIFTYCONSUMPTION": "^CNXCONSUM",
    "NIFTYCOMMODITIES": "MCX.NS",
    "NIFTYAUTO": "^CNXAUTO",
    "NIFTY50VALUE20": "NV20.NS",
    "NIFTY500": "^CRSLDX",
    "NIFTY200": "^CNX200",
    "NIFTY100": "^CNX100",
    "NIFTY": "^NSEI",
    "CNXSMALLCAP": "^CNXSC",
    "CNXREALTY": "^CNXREALTY",
    "CNXPHARMA": "^CNXPHARMA",
    "CNXNIFTYJUNIOR": "^NSMIDCP",
    "CNXMIDCAP": "NIFTY_MIDCAP_100.NS",
    "CNXIT": "^CNXIT",
    "CNXINFRA": "^CNXINFRA",
    "CNXENERGY": "^CNXENERGY",
    "BANKNIFTY": "^NSEBANK"
}
