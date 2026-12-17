import os
import pandas as pd
from datetime import datetime
from google.oauth2 import service_account
from google.cloud import bigquery
from dateutil.relativedelta import relativedelta

CREDS = os.environ['GOOGLE_APPLICATION_CREDENTIALS']
client = bigquery.Client.from_service_account_json(json_credentials_path=CREDS)

plangroup = ['MYG03', 'MYG04', 'MYG05',
             'MYG06', 'MYG07', 'MYG08', 'MYG09', 'MYG10']

premium_tables = ['total_premium', 'renewal_premium']

withdrawals = ['Full Surrender Withdrawals', 'Partial Withdrawal with SC', 'RMD Withdrawals', 'Free Interest Credit Withdrawals',
               'Freelook Withdrawals', 'Cancellation Withdrawals', 'Death Benefit', 'Enhanced Benefit Withdrawals', 'Free Partial Withdrawals']

# ---------------------------------------------------------------------------------------------------------
# Treaty quota share by ISSUE date (Treaty_Terms_Repository, Quota_Share tab, KSKJ_MYGA; KSKJ QS Update 10.9.2026).
# Changed 2026-11-18 (archive reconciliation_11182026.py): every figure used a flat 0.5. KSKJ's settlement now has
# two tabs, 'Settlement (pre 10.1.26)' and 'Settlement (post 10.1.26)', split by issue date, so each figure is
# computed per tier. KSKJ's own quota_share column is not used (their feed still shows 0.5 for post-10/1 MYG03/04).
#   pre  = issued before 2026-10-01: 50% for every plan group
#   post = issued on/after 2026-10-01: MYG03/04 0%, MYG05/06 50%, MYG07-10 90%
# For months before 202610 every policy is 'pre', so results equal the old flat-0.5 figures.
# ---------------------------------------------------------------------------------------------------------
CUTOFF = '2026-10-01'
TIERS = ['pre', 'post']
QS = f"""(CASE WHEN DATE(issue_date) < '{CUTOFF}' THEN 0.5
          WHEN plangroup IN ('MYG03', 'MYG04') THEN 0
          WHEN plangroup IN ('MYG05', 'MYG06') THEN 0.5
          ELSE 0.9 END)"""


def tier_filter(tier):
    return f"DATE(issue_date) < '{CUTOFF}'" if tier == 'pre' else f"DATE(issue_date) >= '{CUTOFF}'"


def _row(set_month, tier, plangroup, type_, query):
    print(query)
    total = None
    for j in client.query(query).result():
        total = j[0]
    result_row = {'set_month': set_month, 'tier': tier, 'plan_group': plangroup, 'type': type_, 'total': total}
    print(result_row)
    return result_row


def query_function(set_month, plangroup, tablename, fieldname, withdrawal_type, tier='pre'):

    if tablename == 'premium':
        query = f'''SELECT SUM({fieldname} * {QS}) FROM `kskj.{tablename}`
                WHERE set_month ="{set_month}" AND plangroup ="{plangroup}" AND {tier_filter(tier)}'''
    elif tablename == 'withdrawals':
        query = f'''SELECT SUM({fieldname} * {QS}) FROM `kskj.{tablename}`
                WHERE set_month ="{set_month}" AND plangroup ="{plangroup}" AND withdrawal_type ="{withdrawal_type}"
                  AND {tier_filter(tier)}'''
    return _row(set_month, tier, plangroup, fieldname if tablename == 'premium' else withdrawal_type, query)


def expenses(set_month, plangroup, expense_type, tier='pre'):
    if expense_type == 'issue':
        query = f'''
        SELECT IFNULL(SUM(37.5 * {QS}), 0)
        FROM `kskj.premium`
        WHERE set_month = '{set_month}'
          AND plangroup = '{plangroup}'
          AND IFNULL(initial_premium, 0) <> 0
          AND {tier_filter(tier)}
        '''
    elif expense_type == 'admin':
        # active policies = distinct policy_number in seriatim with eom_fund_value > 0;
        # inflation: 1.03 ^ (reconciliation set_month year - 2024, the treaty start year), same for every policy
        query = f'''
        SELECT IFNULL(SUM((20/12)*POWER(1.03, ({set_month[:4]} - 2024)) * {QS}), 0)
        FROM (SELECT DISTINCT policy_number, issue_date, plangroup FROM `kskj.seriatim`
              WHERE set_month = "{set_month}" AND plangroup = "{plangroup}" AND eom_fund_value > 0 AND {tier_filter(tier)})
        '''
    return _row(set_month, tier, plangroup, expense_type, query)


def get_previous_month(set_month):

    date = datetime.strptime(set_month, "%Y%m")

    previous_month_date = date - relativedelta(months=1)

    previous_month = previous_month_date.strftime("%Y%m")

    return previous_month


def other(set_month, plangroup, typeres, tier='pre'):
    field = {'reserves': 'stat_reserve', 'interest': '(interest_credited + bonus_credited)',
             'policy_deduction': 'expense_charges', 'account_value': 'eom_fund_value'}[typeres]
    query = f'''
        SELECT SUM({field} * {QS}) from `kskj.seriatim`
        WHERE set_month = "{set_month}" AND plangroup = "{plangroup}" AND {tier_filter(tier)}
        '''
    return _row(set_month, tier, plangroup, typeres, query)


def run_reconciliation(set_month, out_path=None):
    """DB figures per tier (pre / post 10/1/2026 issues) x plan group x type, at the treaty quota share.
    Output columns: set_month, tier, plan_group, type, total."""
    print("Starting the program \n")
    print("Running reconciliation for KSKJ", set_month)

    rows = []
    for tier in TIERS:
        for i in plangroup:
            # Premium
            for j in premium_tables:
                rows.append(query_function(set_month, i, "premium", j, "", tier))
            # Withdrawals
            for j in withdrawals:
                rows.append(query_function(set_month, i, "withdrawals", "withdrawal_amount", j, tier))
            # Commissions
            rows.append(query_function(set_month, i, "premium", "initial_commission", "", tier))
            # Issue Expense (the old script also ran this block twice; once is enough with per-type totals)
            rows.append(expenses(set_month, i, "issue", tier))
            # Admin Expense
            rows.append(expenses(set_month, i, "admin", tier))
            # Reserves, Interest, Policy deduction, ending account value
            for t in ('reserves', 'interest', 'policy_deduction', 'account_value'):
                rows.append(other(set_month, i, t, tier))
    result_df = pd.DataFrame(rows)
    result_df['total'] = result_df['total'].fillna(0)
    print("exporting the result")
    result_df.to_excel(out_path or ('Query Results/KSKJ_reconciliation_result_' + str(set_month) + '.xlsx'), index=False)
    return result_df
