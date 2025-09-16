-- Current loan status
SELECT 
    l.loan_key,
    m.member_id,
    l.loan_amnt,
    l.funded_amnt,
    l.int_rate,
    l.installment,
    l.loan_status,
    l.total_pymnt,
    l.total_rec_int
FROM FACT_LOANS l
JOIN DIM_MEMBER m ON l.member_key = m.member_key
WHERE m.is_current = TRUE
LIMIT 10;

-- Historical changes for a specific loan
SELECT 
    id,
    loan_amnt,
    funded_amnt,
    loan_status,
    valid_from,
    valid_to
FROM DIM_LOAN_HISTORY
WHERE id = [specific_loan_id]
ORDER BY valid_from;

-- Loan performance by grade
SELECT 
    ld.grade,
    COUNT(*) as loan_count,
    AVG(l.loan_amnt) as avg_loan_amount,
    AVG(l.int_rate) as avg_interest_rate,
    SUM(l.total_pymnt) as total_payments,
    SUM(l.total_rec_int) as total_interest
FROM FACT_LOANS l
JOIN DIM_LOAN_DETAILS ld ON l.loan_detail_key = ld.loan_detail_key
WHERE ld.is_current = TRUE
GROUP BY ld.grade
ORDER BY ld.grade;

-- Member loan summary
SELECT 
    m.member_id,
    COUNT(*) as loan_count,
    SUM(l.loan_amnt) as total_borrowed,
    SUM(l.total_pymnt) as total_repaid,
    AVG(l.int_rate) as avg_interest_rate
FROM FACT_LOANS l
JOIN DIM_MEMBER m ON l.member_key = m.member_key
WHERE m.is_current = TRUE
GROUP BY m.member_id
HAVING loan_count > 1
ORDER BY total_borrowed DESC
LIMIT 10;