# boto3 : a module used to connect python to AWS services


import boto3
import os
from dotenv import load_dotenv

# Load environment variables
load_dotenv()


# IAM credentials for s3 bucket acccess
AWS_ACCESS_KEY =  os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_KEY =  os.getenv("AWS_SECRET_ACCESS_KEY")

# s3 details
BUCKET_NAME = 'carsales-databucket'
LOCAL_FILE_NAME = 'cars_export.csv'
S3_FILE_NAME = 'carsales.csv'

try:

    # connect to s3 bucket
    s3_connection = boto3.client(
        "s3",
        aws_access_key_id = AWS_ACCESS_KEY,
        aws_secret_access_key = AWS_SECRET_KEY,
        region_name="ap-southeast-1"

    )
    # names provided in the lhs should be same always

    if s3_connection:
        print("Connection to S3 bucket is successful")

    try:
        # upload file
        s3_connection.upload_file(
                LOCAL_FILE_NAME, #file to upload
                BUCKET_NAME, #the bucket to which the file will be uploaded
                S3_FILE_NAME #the name with which the file will be saved in the bucket
                )
        print("File uploaded successfully ")
    except Exception as e:
        print("File upload failed : ",e)

except Exception as e:
    print("Connection to S3 bucket failed")




