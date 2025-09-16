-- Procedure to process initial data
CREATE OR REPLACE PROCEDURE PROCESS_INITIAL_DATA()
RETURNS STRING
LANGUAGE JAVASCRIPT
EXECUTE AS CALLER
AS
$$
    try {
        // Process member dimension
        snowflake.execute({
            sqlText: `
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
            `
        });
        
        // Process loan details dimension
        snowflake.execute({
            sqlText: `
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
            `
        });
        
        // Process fact table
        snowflake.execute({
            sqlText: `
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
            `
        });
        
        // Populate history table
        snowflake.execute({
            sqlText: `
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
            `
        });
        
        return "Initial data processing completed successfully";
    } catch (err) {
        return "Error: " + err;
    }
$$;

-- Procedure to process delta data
CREATE OR REPLACE PROCEDURE PROCESS_DELTA_DATA()
RETURNS STRING
LANGUAGE JAVASCRIPT
EXECUTE AS CALLER
AS
$$
    try {
        // Update existing records in history table
        snowflake.execute({
            sqlText: `
                UPDATE DIM_LOAN_HISTORY 
                SET valid_to = CURRENT_TIMESTAMP(), is_current = FALSE
                WHERE id IN (SELECT id FROM STG_LOANS) 
                AND is_current = TRUE
            `
        });
        
        // Insert new records into history table
        snowflake.execute({
            sqlText: `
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
            `
        });
        
        // Update fact table with current values
        snowflake.execute({
            sqlText: `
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
            `
        });
        
        return "Delta data processing completed successfully";
    } catch (err) {
        return "Error: " + err;
    }
$$;

-- Create a task to process delta data monthly
CREATE OR REPLACE TASK PROCESS_DELTA_TASK
WAREHOUSE = COMPUTE_WH
SCHEDULE = 'USING CRON 0 0 1 * * America/New_York'
AS
CALL PROCESS_DELTA_DATA();

-- Resume the task
ALTER TASK PROCESS_DELTA_TASK RESUME;