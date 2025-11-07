import pandas as pd

df = pd.read_csv('A1.csv')

final_count_df = df.groupby('customer_id')['amount'].sum().reset_index(name='total_per_customer')

top_5_spenders = final_count_df.sort_values(by='total_per_customer', ascending=False).head(5)

print("Top 5 spenders:\n", top_5_spenders)
