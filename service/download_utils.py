import concurrent.futures
import pandas as pd
import yfinance as yf

def download_recent_data(tickers_list):
    try:
        # Define batch size for parallel downloading
        batch_size = 50  # Adjust this value based on your system's capability
        failed_ticker = []
        success_tickers = []  # List to track successful tickers

        # Split the tickers list into batches
        ticker_batches = [tickers_list[i:i + batch_size] for i in range(0, len(tickers_list), batch_size)]

        def download_batch(tickers):
            try:
                data = yf.download(
                    tickers=tickers,
                    period='1d',
                    interval='1m',
                    group_by='ticker',
                    threads=True,
                    progress=False,
                )
                return data
            except Exception as e:
                print(f"Failed to download data for {tickers}: {str(e)}")
                failed_ticker.extend(tickers)
                return None

        # Use ThreadPoolExecutor to download batches in parallel
        with concurrent.futures.ThreadPoolExecutor() as executor:
            # Download batches in parallel
            future_to_batch = {executor.submit(download_batch, batch): batch for batch in ticker_batches}
            recent_data_list = []

            # Process the results as they come in
            for future in concurrent.futures.as_completed(future_to_batch):
                data = future.result()
                batch_tickers = future_to_batch[future]

                if data is not None and not data.empty:
                    recent_data_list.append(data)
                    success_tickers.extend(batch_tickers)  # Add successful tickers to the list

        # Concatenate data from all successful batches
        if recent_data_list:
            recent_data = pd.concat(recent_data_list, axis=1)
            print(f"Successfully downloaded data for {len(recent_data_list)} batches.")
            print(f"Successfully downloaded data for {len(success_tickers)} tickers: {success_tickers}")
            print(f"Recent data download failed for these {len(failed_ticker)} tickers: {failed_ticker}")
            return recent_data
        else:
            print(f"Failed to download any recent data. Failed tickers: {failed_ticker}")
            return None

    except Exception as e:
        print(f"Failed to download recent data: {str(e)}")
        return None
