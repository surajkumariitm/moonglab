import pandas as pd

df = pd.read_csv('A1.csv')

final_count_df = df.groupby('customer_id')['amount'].sum().reset_index(name='total_per_customer')

print(final_count_df.sample(5))
