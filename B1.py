import json
import pandas as pd


with open('data.json', 'r') as f:
    data = json.load(f)


accounts_df = pd.json_normalize(
    data,
    record_path=['accounts'],
    meta=['customer_id', 'customer_name'],
    errors='ignore'
)

result = accounts_df[['customer_name', 'customer_id', 'account_type', 'balance']].rename(
    columns={
        'customer_id': 'customer',
        'account_type': 'account_type',
        'balance': 'balance',
        'customer_name': 'customer_name'
    }
).reset_index(drop=True)

print(result.head())
