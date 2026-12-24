import pandas as pd
from datetime import datetime
from pathlib import Path


PROJECT_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_DIR / "data" / "raw"
CLEAN_DIR = PROJECT_DIR / "data" / "clean"


def transform():
    users_df = pd.read_csv(RAW_DIR / "users.csv")

    users_df['signup_at'] = pd.to_datetime(
    users_df['signup_at'], utc=True,
    errors='coerce'
    )
    users_df = users_df.fillna({
    'user_id': 'Unknown',
    'full_name': 'Unknown',
    'email': 'Unknown',
    'phone_number': 'Unknown',
    'city':'Unknown',
    'signup_at': datetime
    })

    courier_df = pd.read_csv(RAW_DIR / "courier.csv")

    courier_df['created_at'] = pd.to_datetime(
    courier_df['created_at'], utc=True,
    errors='coerce'
    )

    orders_df = pd.read_csv(RAW_DIR / "order_items.csv")
    orders_df['created_at'] = pd.to_datetime(
    orders_df['created_at'], utc=True,
    errors='coerce')

    payment_df = pd.read_csv(RAW_DIR / "payment.csv")

    payment_df['updated_at'] = pd.to_datetime(
    payment_df['created_at'], utc=True,
    errors='coerce')

    restaurant = pd.read_csv(RAW_DIR / "restaurants.csv")

    for col in ['updated_at', 'created_at']:
        restaurant[col] = pd.to_datetime(
        restaurant[col], utc=True,
        errors='coerce'
    )



    courier_df = pd.read_csv(RAW_DIR/'courier_shifts_incentives_1e2XiRVJRNc3TL6L2T6Nq8SdoJVf-j5mRwXTWDHYSIsA.csv')

    marketing = pd.read_csv(RAW_DIR/'marketing.csv')
    target = ['start_date','end_date']
    for col in target:
        marketing[col] = pd.to_datetime(
            marketing[col], utc=True,
            errors='coerce'
        )

    restaurant = pd.read_csv(RAW_DIR/'restaurant.csv')
    target = ['effective_from', 'effective_to']
    for col in target:
        restaurant[col] = pd.to_datetime(
            restaurant[col], utc=True,
            errors='coerce'
        )

    support = pd.read_csv(RAW_DIR/'support.csv')
    support['created_at'] = pd.to_datetime(
        support['created_at'], utc=True,
        errors='coerce'
    )

    # s3 bucket data transformation
    folder = Path(
    r"C:\Users\izuch\Desktop\project\CDE_bootcamp\CDE_Capstone_project",
    r"cde_capstone_project\data\raw\s3_downloads\cdebite\driver_gps_pings")

    files = list(folder.rglob("*.parquet"))
    driver_gps = pd.concat(
        [pd.read_parquet(file) for file in files],
        ignore_index=True
    )

    folder = Path(
     r"C:\Users\izuch\Desktop\project\CDE_bootcamp\CDE_Capstone_project",
     r"cde_capstone_project\data\raw\s3_downloads\cdebite\app_events"
    )

    app_event_files = list(folder.rglob("*.parquet"))
    app_event = pd.concat(
        [pd.read_parquet(file) for file in app_event_files],
        ignore_index=True
    )


    app_event.to_csv(CLEAN_DIR/'app_event.csv')
    driver_gps.to_csv(CLEAN_DIR/'driver_gps.csv')
    
    support.to_csv(CLEAN_DIR/'support_google.csv', index=False)
    courier_df.to_csv(CLEAN_DIR/'courier_google.csv', index=False)
    marketing.to_csv(CLEAN_DIR/'marketing_google.csv', index=False)
    restaurant.to_csv(CLEAN_DIR/'restaurant_google.csv', index=False)
    

    # save clean dataset to to clean folder
    CLEAN_DIR.mkdir(parents=True, exist_ok=True)
    courier_df.to_csv(CLEAN_DIR / "courier_df.csv", index=False)
    orders_df.to_csv(CLEAN_DIR / "orders_df.csv", index=False)
    payment_df.to_csv(CLEAN_DIR / "payment_df.csv", index=False)
    users_df.to_csv(CLEAN_DIR / "users_df.csv", index=False)
    restaurant.to_csv(CLEAN_DIR / "restaurant.csv", index=False)



if __name__ == "__main__":
    transform()