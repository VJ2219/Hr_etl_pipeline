import time
import pandas as pd
from email.message import EmailMessage
import smtplib
from datetime import datetime
from sqlalchemy import create_engine
import logging
import json

# Load config
with open('config.json') as f:
    config = json.load(f)

db_user = config['db_user']
db_pass = config['db_pass']
db_name = config['db_name']
email_user = config['email_user']
email_pass = config['email_pass']
receiver_email = config['receiver_email']

# Logging setup
logging.basicConfig(
    filename='pipeline.log',
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

# Fetch data from MySQL
def fetch_data_from_mysql():
    logging.info("Connecting to MySQL and fetching data...")
    engine = create_engine(f"mysql+pymysql://{db_user}:{db_pass}@localhost/{db_name}")
    query = "SELECT * FROM employee"
    df = pd.read_sql(query, engine)
    return df

# Transform data
def transform_data(df):
    logging.info("Transforming data...")
    df['hire_date'] = pd.to_datetime(df['hire_date'])
    df['TenureYears'] = round((datetime.now() - df['hire_date']).dt.days / 365, 1)
    df['SalaryFormatted'] = df['salary'].apply(lambda x: f"₹{x:,.2f}")
    df['ReportGeneratedAt'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    return df

# Send error email
def send_error_email(error_msg):
    logging.error("Sending error notification email...")
    msg = EmailMessage()
    msg['Subject'] = 'ETL Pipeline Failure'
    msg['From'] = email_user
    msg['To'] = receiver_email
    msg.set_content(f"The ETL pipeline failed with the following error:\n\n{error_msg}")
    try:
        with smtplib.SMTP_SSL('smtp.gmail.com', 465) as smtp:
            smtp.login(email_user, email_pass)
            smtp.send_message(msg)
        logging.info("Error email sent successfully.")
    except Exception as e:
        logging.error(f"Failed to send error email: {e}")

# Send email with report
def send_email_report(df):
    logging.info("Sending email report...")
    filename = f"employee_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    df.to_csv(filename, index=False)

    num_employees = len(df)
    avg_salary = df['salary'].mean()
    latest_hire = df['hire_date'].max().strftime('%Y-%m-%d')

    email_body = (
        f"Please find attached the latest employee report.\n\n"
        f"Summary:\n"
        f"- Total Employees: {num_employees}\n"
        f"- Average Salary: ₹{avg_salary:,.2f}\n"
        f"- Latest Hire Date: {latest_hire}\n"
    )

    msg = EmailMessage()
    msg['Subject'] = 'Automated Employee Report from MySQL'
    msg['From'] = email_user
    msg['To'] = receiver_email
    msg.set_content(email_body)

    with open(filename, 'rb') as f:
        msg.add_attachment(
            f.read(),
            maintype='application',
            subtype='csv',
            filename=filename
        )

    # Retry sending email
    max_retries = 3
    for attempt in range(max_retries):
        try:
            with smtplib.SMTP_SSL('smtp.gmail.com', 465) as smtp:
                smtp.login(email_user, email_pass)
                smtp.send_message(msg)
            logging.info("Email sent successfully.")
            break
        except Exception as e:
            logging.warning(f"Email attempt {attempt + 1} failed: {e}")
            time.sleep(5)
    else:
        logging.error("All email sending attempts failed")
        send_error_email("All email sending attempts failed")

# Pipeline runner
def run_pipeline():
    logging.info("Starting ETL pipeline")
    df = fetch_data_from_mysql()
    df = transform_data(df)
    send_email_report(df)
    logging.info("Pipeline completed successfully")

# Execute once or loop with interval
if __name__ == "__main__":
    try:
        run_pipeline()
    except Exception as e:
        logging.error(f"Pipeline failed: {e}")
        send_error_email(str(e))
