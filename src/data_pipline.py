import os
import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

class P2PDataPipeline:
    def __init__(self):
        self.conn = snowflake.connector.connect(
            user=os.getenv('SNOWFLAKE_USER'),
            password=os.getenv('SNOWFLAKE_PASSWORD'),
            account=os.getenv('SNOWFLAKE_ACCOUNT'),
            warehouse=os.getenv('SNOWFLAKE_WAREHOUSE'),
            database=os.getenv('SNOWFLAKE_DATABASE'),
            schema=os.getenv('SNOWFLAKE_SCHEMA')
        )
        
    def create_tables(self):
        """Create the necessary tables in Snowflake"""
        create_tables_sql = """
        -- Create staging table
        CREATE OR REPLACE TABLE STG_LOANS (
            id NUMBER,
            member_id NUMBER,
            loan_amnt NUMBER,
            funded_amnt NUMBER,
            term VARCHAR(50),
            int_rate NUMBER,
            installment NUMBER,
            grade VARCHAR(10),
            sub_grade VARCHAR(10),
            emp_title VARCHAR(255),
            emp_length VARCHAR(50),
            home_ownership VARCHAR(50),
            annual_inc NUMBER,
            verification_status VARCHAR(50),
            issue_d VARCHAR(50),
            loan_status VARCHAR(50),
            descr VARCHAR(1000),
            purpose VARCHAR(100),
            title VARCHAR(255),
            zip_code VARCHAR(20),
            addr_state VARCHAR(10),
            dti NUMBER,
            delinq_2yrs NUMBER,
            earliest_cr_line VARCHAR(50),
            fico_range_low NUMBER,
            fico_range_high NUMBER,
            inq_last_6mths NUMBER,
            mths_since_last_delinq NUMBER,
            mths_since_last_record NUMBER,
            open_acc NUMBER,
            pub_rec NUMBER,
            revol_bal NUMBER,
            revol_util NUMBER,
            total_acc NUMBER,
            initial_list_status VARCHAR(10),
            out_prncp NUMBER,
            out_prncp_inv NUMBER,
            total_pymnt NUMBER,
            total_pymnt_inv NUMBER,
            total_rec_prncp NUMBER,
            total_rec_int NUMBER,
            total_rec_late_fee NUMBER,
            recoveries NUMBER,
            collection_recovery_fee NUMBER,
            last_pymnt_d VARCHAR(50),
            last_pymnt_amnt NUMBER,
            next_pymnt_d VARCHAR(50),
            last_credit_pull_d VARCHAR(50),
            collections_12_mths_ex_med NUMBER,
            mths_since_last_major_derog NUMBER,
            policy_code NUMBER,
            application_type VARCHAR(50),
            annual_inc_joint NUMBER,
            dti_joint NUMBER,
            verification_status_joint VARCHAR(50),
            acc_now_delinq NUMBER,
            tot_coll_amt NUMBER,
            tot_cur_bal NUMBER,
            open_acc_6m NUMBER,
            open_il_6m NUMBER,
            open_il_12m NUMBER,
            open_il_24m NUMBER,
            mths_since_rcnt_il NUMBER,
            total_bal_il NUMBER,
            il_util NUMBER,
            open_rv_12m NUMBER,
            open_rv_24m NUMBER,
            max_bal_bc NUMBER,
            all_util NUMBER,
            total_rev_hi_lim NUMBER,
            inq_fi NUMBER,
            total_cu_tl NUMBER,
            inq_last_12m NUMBER,
            acc_open_past_24mths NUMBER,
            avg_cur_bal NUMBER,
            bc_open_to_buy NUMBER,
            bc_util NUMBER,
            chargeoff_within_12_mths NUMBER,
            delinq_amnt NUMBER,
            mo_sin_old_il_acct NUMBER,
            mo_sin_old_rev_tl_op NUMBER,
            mo_sin_rcnt_rev_tl_op NUMBER,
            mo_sin_rcnt_tl NUMBER,
            mort_acc NUMBER,
            mths_since_recent_bc NUMBER,
            mths_since_recent_bc_dlq NUMBER,
            mths_since_recent_inq NUMBER,
            mths_since_recent_revol_delinq NUMBER,
            num_accts_ever_120_pd NUMBER,
            num_actv_bc_tl NUMBER,
            num_actv_rev_tl NUMBER,
            num_bc_sats NUMBER,
            num_bc_tl NUMBER,
            num_il_tl NUMBER,
            num_op_rev_tl NUMBER,
            num_rev_accts NUMBER,
            num_rev_tl_bal_gt_0 NUMBER,
            num_sats NUMBER,
            num_tl_120dpd_2m NUMBER,
            num_tl_30dpd NUMBER,
            num_tl_90g_dpd_24m NUMBER,
            num_tl_op_past_12m NUMBER,
            pct_tl_nvr_dlq NUMBER,
            percent_bc_gt_75 NUMBER,
            pub_rec_bankruptcies NUMBER,
            tax_liens NUMBER,
            tot_hi_cred_lim NUMBER,
            total_bal_ex_mort NUMBER,
            total_bc_limit NUMBER,
            total_il_high_credit_limit NUMBER,
            revol_bal_joint NUMBER,
            sec_app_fico_range_low NUMBER,
            sec_app_fico_range_high NUMBER,
            sec_app_earliest_cr_line VARCHAR(50),
            sec_app_inq_last_6mths NUMBER,
            sec_app_mort_acc NUMBER,
            sec_app_open_acc NUMBER,
            sec_app_revol_util NUMBER,
            sec_app_open_il_6m NUMBER,
            sec_app_open_il_12m NUMBER,
            sec_app_open_il_24m NUMBER,
            sec_app_mths_since_rcnt_il NUMBER,
            sec_app_chargeoff_within_12_mths NUMBER,
            sec_app_collections_12_mths_ex_med NUMBER,
            sec_app_mths_since_last_major_derog NUMBER,
            disburse_d VARCHAR(50),
            debt_settlement_flag VARCHAR(10),
            debt_settlement_flag_date VARCHAR(50),
            settlement_status VARCHAR(50),
            settlement_date VARCHAR(50),
            settlement_amount NUMBER,
            settlement_percentage NUMBER,
            settlement_term NUMBER,
            batch_date DATE
        );

        -- Create dimension tables
        CREATE OR REPLACE TABLE DIM_MEMBER (
            member_key NUMBER AUTOINCREMENT PRIMARY KEY,
            member_id NUMBER,
            annual_inc NUMBER,
            verification_status VARCHAR(50),
            home_ownership VARCHAR(50),
            addr_state VARCHAR(10),
            zip_code VARCHAR(20),
            dti NUMBER,
            emp_length VARCHAR(50),
            emp_title VARCHAR(255),
            valid_from TIMESTAMP_NTZ,
            valid_to TIMESTAMP_NTZ,
            is_current BOOLEAN
        );

        CREATE OR REPLACE TABLE DIM_LOAN_DETAILS (
            loan_detail_key NUMBER AUTOINCREMENT PRIMARY KEY,
            id NUMBER,
            term VARCHAR(50),
            grade VARCHAR(10),
            sub_grade VARCHAR(10),
            purpose VARCHAR(100),
            title VARCHAR(255),
            initial_list_status VARCHAR(10),
            application_type VARCHAR(50),
            policy_code NUMBER,
            valid_from TIMESTAMP_NTZ,
            valid_to TIMESTAMP_NTZ,
            is_current BOOLEAN
        );

        -- Create fact table
        CREATE OR REPLACE TABLE FACT_LOANS (
            loan_key NUMBER AUTOINCREMENT PRIMARY KEY,
            member_key NUMBER,
            loan_detail_key NUMBER,
            loan_amnt NUMBER,
            funded_amnt NUMBER,
            int_rate NUMBER,
            installment NUMBER,
            issue_d VARCHAR(50),
            loan_status VARCHAR(50),
            out_prncp NUMBER,
            out_prncp_inv NUMBER,
            total_pymnt NUMBER,
            total_pymnt_inv NUMBER,
            total_rec_prncp NUMBER,
            total_rec_int NUMBER,
            total_rec_late_fee NUMBER,
            recoveries NUMBER,
            collection_recovery_fee NUMBER,
            last_pymnt_d VARCHAR(50),
            last_pymnt_amnt NUMBER,
            next_pymnt_d VARCHAR(50),
            last_credit_pull_d VARCHAR(50),
            batch_date DATE,
            FOREIGN KEY (member_key) REFERENCES DIM_MEMBER(member_key),
            FOREIGN KEY (loan_detail_key) REFERENCES DIM_LOAN_DETAILS(loan_detail_key)
        );

        -- Create history table for SCD Type 2
        CREATE OR REPLACE TABLE DIM_LOAN_HISTORY (
            history_key NUMBER AUTOINCREMENT PRIMARY KEY,
            id NUMBER,
            member_id NUMBER,
            loan_amnt NUMBER,
            funded_amnt NUMBER,
            term VARCHAR(50),
            int_rate NUMBER,
            installment NUMBER,
            grade VARCHAR(10),
            sub_grade VARCHAR(10),
            emp_title VARCHAR(255),
            emp_length VARCHAR(50),
            home_ownership VARCHAR(50),
            annual_inc NUMBER,
            verification_status VARCHAR(50),
            issue_d VARCHAR(50),
            loan_status VARCHAR(50),
            purpose VARCHAR(100),
            title VARCHAR(255),
            zip_code VARCHAR(20),
            addr_state VARCHAR(10),
            dti NUMBER,
            valid_from TIMESTAMP_NTZ,
            valid_to TIMESTAMP_NTZ,
            is_current BOOLEAN
        );
        """
        
        # Execute SQL commands
        cursor = self.conn.cursor()
        try:
            cursor.execute("CREATE DATABASE IF NOT EXISTS P2P_LENDING")
            cursor.execute("USE DATABASE P2P_LENDING")
            cursor.execute("CREATE SCHEMA IF NOT EXISTS P2P")
            cursor.execute("USE SCHEMA P2P")
            
            # Split and execute each SQL command
            for statement in create_tables_sql.split(';'):
                if statement.strip():
                    cursor.execute(statement)
            print("Tables created successfully")
        except Exception as e:
            print(f"Error creating tables: {e}")
        finally:
            cursor.close()
    
    def load_initial_data(self, file_path):
        """Load initial data from CSV file"""
        try:
            # Read CSV file
            df = pd.read_csv(file_path)
            df['batch_date'] = pd.to_datetime('2018-12-31')
            
            # Load data to staging table
            success, nchunks, nrows, _ = write_pandas(
                self.conn, 
                df, 
                'STG_LOANS',
                database=os.getenv('SNOWFLAKE_DATABASE'),
                schema=os.getenv('SNOWFLAKE_SCHEMA')
            )
            
            if success:
                print(f"Successfully loaded {nrows} rows from {file_path}")
                self.process_initial_data()
            else:
                print("Failed to load data")
                
        except Exception as e:
            print(f"Error loading initial data: {e}")
    
    def process_initial_data(self):
        """Process initial data into dimension and fact tables"""
        try:
            cursor = self.conn.cursor()
            
            # Process member dimension (SCD Type 2)
            cursor.execute("""
                INSERT INTO DIM_MEMBER (
                    member_id, annual_inc, verification_status, home_ownership,
                    addr_state, zip_code, dti, emp_length, emp_title,
                    valid_from, valid_to, is_current
                )
                SELECT 
                    member_id, annual_inc, verification_status, home_ownership,
                    addr_state, zip_code, dti, emp_length, emp_title,
                    '2018-12-31'::TIMESTAMP_NTZ, '9999-12-31'::TIMESTAMP_NTZ, TRUE
                FROM STG_LOANS
                GROUP BY member_id, annual_inc, verification_status, home_ownership,
                         addr_state, zip_code, dti, emp_length, emp_title
            """)
            
            # Process loan details dimension (SCD Type 2)
            cursor.execute("""
                INSERT INTO DIM_LOAN_DETAILS (
                    id, term, grade, sub_grade, purpose, title,
                    initial_list_status, application_type, policy_code,
                    valid_from, valid_to, is_current
                )
                SELECT 
                    id, term, grade, sub_grade, purpose, title,
                    initial_list_status, application_type, policy_code,
                    '2018-12-31'::TIMESTAMP_NTZ, '9999-12-31'::TIMESTAMP_NTZ, TRUE
                FROM STG_LOANS
            """)
            
            # Process fact table
            cursor.execute("""
                INSERT INTO FACT_LOANS (
                    member_key, loan_detail_key, loan_amnt, funded_amnt,
                    int_rate, installment, issue_d, loan_status, out_prncp,
                    out_prncp_inv, total_pymnt, total_pymnt_inv, total_rec_prncp,
                    total_rec_int, total_rec_late_fee, recoveries, collection_recovery_fee,
                    last_pymnt_d, last_pymnt_amnt, next_pymnt_d, last_credit_pull_d, batch_date
                )
                SELECT 
                    m.member_key, 
                    ld.loan_detail_key,
                    s.loan_amnt,
                    s.funded_amnt,
                    s.int_rate,
                    s.installment,
                    s.issue_d,
                    s.loan_status,
                    s.out_prncp,
                    s.out_prncp_inv,
                    s.total_pymnt,
                    s.total_pymnt_inv,
                    s.total_rec_prncp,
                    s.total_rec_int,
                    s.total_rec_late_fee,
                    s.recoveries,
                    s.collection_recovery_fee,
                    s.last_pymnt_d,
                    s.last_pymnt_amnt,
                    s.next_pymnt_d,
                    s.last_credit_pull_d,
                    s.batch_date
                FROM STG_LOANS s
                JOIN DIM_MEMBER m ON s.member_id = m.member_id AND m.is_current = TRUE
                JOIN DIM_LOAN_DETAILS ld ON s.id = ld.id AND ld.is_current = TRUE
            """)
            
            # Populate history table
            cursor.execute("""
                INSERT INTO DIM_LOAN_HISTORY (
                    id, member_id, loan_amnt, funded_amnt, term, int_rate,
                    installment, grade, sub_grade, emp_title, emp_length,
                    home_ownership, annual_inc, verification_status, issue_d,
                    loan_status, purpose, title, zip_code, addr_state, dti,
                    valid_from, valid_to, is_current
                )
                SELECT 
                    s.id,
                    s.member_id,
                    s.loan_amnt,
                    s.funded_amnt,
                    s.term,
                    s.int_rate,
                    s.installment,
                    s.grade,
                    s.sub_grade,
                    s.emp_title,
                    s.emp_length,
                    s.home_ownership,
                    s.annual_inc,
                    s.verification_status,
                    s.issue_d,
                    s.loan_status,
                    s.purpose,
                    s.title,
                    s.zip_code,
                    s.addr_state,
                    s.dti,
                    '2018-12-31'::TIMESTAMP_NTZ,
                    '9999-12-31'::TIMESTAMP_NTZ,
                    TRUE
                FROM STG_LOANS s
            """)
            
            print("Initial data processing completed successfully")
            
        except Exception as e:
            print(f"Error processing initial data: {e}")
        finally:
            cursor.close()
    
    def load_delta_data(self, file_path):
        """Load delta data from CSV file"""
        try:
            # Read CSV file
            df = pd.read_csv(file_path)
            df['batch_date'] = pd.to_datetime('2019-01-31')
            
            # Load data to staging table
            success, nchunks, nrows, _ = write_pandas(
                self.conn, 
                df, 
                'STG_LOANS',
                database=os.getenv('SNOWFLAKE_DATABASE'),
                schema=os.getenv('SNOWFLAKE_SCHEMA')
            )
            
            if success:
                print(f"Successfully loaded {nrows} rows from {file_path}")
                self.process_delta_data()
            else:
                print("Failed to load delta data")
                
        except Exception as e:
            print(f"Error loading delta data: {e}")
    
    def process_delta_data(self):
        """Process delta data with SCD Type 2 handling"""
        try:
            cursor = self.conn.cursor()
            
            # Update existing records in history table to set valid_to and is_current
            cursor.execute("""
                UPDATE DIM_LOAN_HISTORY 
                SET valid_to = CURRENT_TIMESTAMP(), is_current = FALSE
                WHERE id IN (SELECT id FROM STG_LOANS) 
                AND is_current = TRUE
            """)
            
            # Insert new records into history table
            cursor.execute("""
                INSERT INTO DIM_LOAN_HISTORY (
                    id, member_id, loan_amnt, funded_amnt, term, int_rate,
                    installment, grade, sub_grade, emp_title, emp_length,
                    home_ownership, annual_inc, verification_status, issue_d,
                    loan_status, purpose, title, zip_code, addr_state, dti,
                    valid_from, valid_to, is_current
                )
                SELECT 
                    s.id,
                    s.member_id,
                    s.loan_amnt,
                    s.funded_amnt,
                    s.term,
                    s.int_rate,
                    s.installment,
                    s.grade,
                    s.sub_grade,
                    s.emp_title,
                    s.emp_length,
                    s.home_ownership,
                    s.annual_inc,
                    s.verification_status,
                    s.issue_d,
                    s.loan_status,
                    s.purpose,
                    s.title,
                    s.zip_code,
                    s.addr_state,
                    s.dti,
                    CURRENT_TIMESTAMP(),
                    '9999-12-31'::TIMESTAMP_NTZ,
                    TRUE
                FROM STG_LOANS s
            """)
            
            # Update fact table with current values
            cursor.execute("""
                MERGE INTO FACT_LOANS f
                USING (
                    SELECT 
                        m.member_key, 
                        ld.loan_detail_key,
                        s.loan_amnt,
                        s.funded_amnt,
                        s.int_rate,
                        s.installment,
                        s.issue_d,
                        s.loan_status,
                        s.out_prncp,
                        s.out_prncp_inv,
                        s.total_pymnt,
                        s.total_pymnt_inv,
                        s.total_rec_prncp,
                        s.total_rec_int,
                        s.total_rec_late_fee,
                        s.recoveries,
                        s.collection_recovery_fee,
                        s.last_pymnt_d,
                        s.last_pymnt_amnt,
                        s.next_pymnt_d,
                        s.last_credit_pull_d,
                        s.batch_date,
                        s.id
                    FROM STG_LOANS s
                    JOIN DIM_MEMBER m ON s.member_id = m.member_id AND m.is_current = TRUE
                    JOIN DIM_LOAN_DETAILS ld ON s.id = ld.id AND ld.is_current = TRUE
                ) s ON f.loan_key = s.id
                WHEN MATCHED THEN 
                    UPDATE SET
                        f.loan_amnt = s.loan_amnt,
                        f.funded_amnt = s.funded_amnt,
                        f.int_rate = s.int_rate,
                        f.installment = s.installment,
                        f.issue_d = s.issue_d,
                        f.loan_status = s.loan_status,
                        f.out_prncp = s.out_prncp,
                        f.out_prncp_inv = s.out_prncp_inv,
                        f.total_pymnt = s.total_pymnt,
                        f.total_pymnt_inv = s.total_pymnt_inv,
                        f.total_rec_prncp = s.total_rec_prncp,
                        f.total_rec_int = s.total_rec_int,
                        f.total_rec_late_fee = s.total_rec_late_fee,
                        f.recoveries = s.recoveries,
                        f.collection_recovery_fee = s.collection_recovery_fee,
                        f.last_pymnt_d = s.last_pymnt_d,
                        f.last_pymnt_amnt = s.last_pymnt_amnt,
                        f.next_pymnt_d = s.next_pymnt_d,
                        f.last_credit_pull_d = s.last_credit_pull_d,
                        f.batch_date = s.batch_date
                WHEN NOT MATCHED THEN
                    INSERT (
                        member_key, loan_detail_key, loan_amnt, funded_amnt,
                        int_rate, installment, issue_d, loan_status, out_prncp,
                        out_prncp_inv, total_pymnt, total_pymnt_inv, total_rec_prncp,
                        total_rec_int, total_rec_late_fee, recoveries, collection_recovery_fee,
                        last_pymnt_d, last_pymnt_amnt, next_pymnt_d, last_credit_pull_d, batch_date
                    )
                    VALUES (
                        s.member_key, s.loan_detail_key, s.loan_amnt, s.funded_amnt,
                        s.int_rate, s.installment, s.issue_d, s.loan_status, s.out_prncp,
                        s.out_prncp_inv, s.total_pymnt, s.total_pymnt_inv, s.total_rec_prncp,
                        s.total_rec_int, s.total_rec_late_fee, s.recoveries, s.collection_recovery_fee,
                        s.last_pymnt_d, s.last_pymnt_amnt, s.next_pymnt_d, s.last_credit_pull_d, s.batch_date
                    )
            """)
            
            print("Delta data processing completed successfully")
            
        except Exception as e:
            print(f"Error processing delta data: {e}")
        finally:
            cursor.close()
    
    def close_connection(self):
        """Close the database connection"""
        self.conn.close()

# Main execution
if __name__ == "__main__":
    pipeline = P2PDataPipeline()
    
    # Create tables
    pipeline.create_tables()
    
    # Load initial data
    pipeline.load_initial_data("loan_report_20181231.csv")
    
    # Load delta data
    pipeline.load_delta_data("loan_report_20190131.csv")
    
    # Close connection
    pipeline.close_connection()