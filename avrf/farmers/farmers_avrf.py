import pandas as pd
from datetime import datetime
from google.cloud import bigquery
from dateutil.relativedelta import relativedelta

CREDS = os.environ['GOOGLE_APPLICATION_CREDENTIALS']
client = bigquery.Client.from_service_account_json(json_credentials_path=CREDS)

def get_previous_month(set_month):
    # Parse the set_month string into a datetime object
    date = datetime.strptime(set_month, "%Y%m")

    # Subtract one month
    previous_month_date = date - relativedelta(months=1)

    # Format the result back into the "YYYYMM" string format
    previous_month = previous_month_date.strftime("%Y%m")

    return previous_month

def parse_year_month(date_str):
    return datetime.strptime(date_str, "%Y%m").replace(day=1).date()

def create_query(month, product):
    if product =='myga':
        query = f'''
        #DECLARE month STRING DEFAULT "202508";

        #Part 1 inforce policies

        #STARTS HERE

        #-------------------------------------------------------------#

        WITH death_list as (
        select policy_number, (SELECT max(set_month) from `farmers.seriatim`  WHERE policy_number = d.policy_number GROUP by policy_number) as set_month, mAX(d.quotashare) as quotashare, SUM(net_amount) as net_amount from `farmers.death_claims` d WHERE set_month = "{month}"
        GROUP BY policy_number
        )

        SELECT 
        "{month}" as set_month,
        f.mpolicy as policy_number, 
        DATE(f.missdt) as issue_date,
        f.mage as issue_age,
        f.missuest as issue_state,
        IFNULL(f.mcurrbal*converge_qs,0) as beginning_av,
        IFNULL(f1.mcurrbal*converge_qs,0) as end_av,  
        IFNULL(f.converge_qs,0) as converge_qs,
        IFNULL(f1.int_diff*converge_qs,0) as int_in_current_month,
        IFNULL((SELECT SUM(gross_premium*quota_share) FROM `farmers.premium` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) as premium,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers.rmd` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) AS ceded_RMD,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers.partial_surrender` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) AS ceded_partial,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers.other` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) AS ceded_free_wd,
        IFNULL((SELECT SUM(net_amount) FROM `farmers.cancellation` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) AS ceded_cancellation,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers.full_surrender` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) AS full_surrenders,
        IFNULL((SELECT SUM(net_amount) FROM `farmers.death_claims` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) AS death_claim,
        IFNULL((SELECT SUM(diff * quota_share) AS total
            FROM `farmers.combined_gl`
            WHERE set_month = "{month}"
            AND policy_id = f.mpolicy
            AND account_number = '1-C00-4650-101'
            AND description IN (
                'Annuity Regular Distribution',
                'Annuity RMD',
                'Annuity Partial Surrender',
                'Annuity Full Surrender'
            ) 
            GROUP by policy_id ) ,0) as market_value_adjustment,
            IFNULL((SELECT SUM(diff * quota_share) AS total
            FROM `farmers.combined_gl`
            WHERE set_month = "{month}"
            AND policy_id = f.mpolicy
            AND account_number = '1-C00-4650-101'
            AND description IN (
                'Annuity Regular Distribution',
                'Annuity RMD',
                'Annuity Partial Surrender',
                'Annuity Full Surrender'
            )
            GROUP by policy_id ) ,0) as surrender_charge,

        0 as dropped_policy_check,
        0 as new_policy_check
        FROM `farmers.seriatim_new` f
        LEFT JOIN (
            SELECT 
            f1.mpolicy,
            f1.set_month,
            f1.mcurrbal,
            f1.int_diff,
            f1.mschg,
            f1.current_status,
            f1.spousal_cont
            FROM `farmers.seriatim_new` f1
            WHERE f1.set_month = "{month}"
        ) f1 ON f.mpolicy = f1.mpolicy
        WHERE f.set_month = "{get_previous_month(month)}" and f1.mpolicy is not NULL AND f1.current_status ='Active' and f1.spousal_cont = 0
        

        UNION ALL
        #new policies
        SELECT 
        f3.set_month,
        f3.mpolicy as policy_number, 
        DATE(f3.missdt) as issue_date,
        f3.mage as issue_age,
        f3.missuest as issue_state,
        0 as beginning_av,
        IFNULL(f3.mcurrbal*converge_qs,0) as end_av, 
        IFNULL(f3.converge_qs,0) as converge_qs,
        IFNULL(f3.mint*converge_qs,0) as int_in_current_month,
        IFNULL((SELECT SUM(gross_premium*quota_share) FROM `farmers.premium` WHERE set_month = "{month}" AND f3.mpolicy = policy_number),0) as premium,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers.rmd` WHERE set_month = "{month}" AND f3.mpolicy = policy_number),0) AS ceded_RMD,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers.partial_surrender` WHERE set_month = "{month}" AND f3.mpolicy = policy_number),0) AS ceded_partial,
            
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers.other` WHERE set_month = "{month}" AND f3.mpolicy = policy_number),0) AS ceded_free_wd,
        IFNULL((SELECT SUM(net_amount) FROM `farmers.cancellation` WHERE set_month = "{month}" AND f3.mpolicy = policy_number),0) AS ceded_cancellation,

        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers.full_surrender` WHERE set_month = "{month}" AND f3.mpolicy = policy_number),0) AS full_surrenders,
        0 AS death_claim,

        IFNULL((SELECT SUM(diff * quota_share) AS total
            FROM `farmers.combined_gl`
            WHERE set_month = "{month}"
            AND policy_id = f3.mpolicy
            AND account_number = '1-C00-4650-101'
            AND description IN (
                'Annuity Regular Distribution',
                'Annuity RMD',
                'Annuity Partial Surrender',
                'Annuity Full Surrender'
            ) 
            GROUP by policy_id ) ,0) as market_value_adjustment,
        IFNULL((SELECT SUM(diff * quota_share) AS total
            FROM `farmers.combined_gl`
            WHERE set_month = "{month}"
            AND policy_id = f3.mpolicy
            AND account_number = '1-C00-4650-101'
            AND description IN (
                'Annuity Regular Distribution',
                'Annuity RMD',
                'Annuity Partial Surrender',
                'Annuity Full Surrender'
            )
            GROUP by policy_id ) ,0) as surrender_charge,
        0 as dropped_policy_check,
        1 as new_policy_check
        FROM `farmers.seriatim_new` f3
        WHERE f3.set_month = "{month}" AND f3.mpolicy NOT IN (SELECT mpolicy FROM `farmers.seriatim_new` WHERE set_month = "{get_previous_month(month)}")

        UNION ALL

        #Death only from death list

        SELECT 
        f4.set_month,
        f4.policy_number, 
        (SELECT issue_date FROM `farmers.seriatim` WHERE policy_number = f4.policy_number and set_month = f4.set_month) as issue_date,
        (SELECT issue_age FROM `farmers.seriatim` WHERE policy_number = f4.policy_number and set_month = f4.set_month) as issue_age,
        (SELECT issue_state FROM `farmers.seriatim` WHERE policy_number = f4.policy_number and set_month = f4.set_month) as issue_state,
        IFNULL((SELECT gross_account_value*quota_share FROM `farmers.seriatim` WHERE policy_number = f4.policy_number and set_month = f4.set_month),0) as beginning_av,
        0 as end_av,
        IFNULL(f4.quotashare,0) as converge_qs,
        0 as int_in_current_month,
        0 as premium,
        0 AS ceded_RMD,
        0 AS ceded_partial,
        0 AS ceded_free_wd,
        0 AS ceded_cancellation,
        0 as full_surrender,
        IFNULL(f4.net_amount*f4.quotashare,0) as death_claim,
        0 as market_value_adjustment,
        0 as surrender_charge,
        1 as dropped_policy_check,
        0 as new_policy_check
        FROM death_list as f4 WHERE f4.quotashare >0

        UNION ALL
        #DROPPED POLICIES STARTS HERE
        #-----------------------------------------------------------------------------------------------------------------------------------# only surrender and dropped policies   
        SELECT 
        "{month}" as set_month,
        f2.mpolicy as policy_number, 
        DATE(f2.missdt) as issue_date,
        f2.mage as issue_age,
        f2.missuest as issue_state,
        IFNULL(f2.mcurrbal*f2.converge_qs,0) as beginning_av,
        0 as end_av,  
        IFNULL(f2.converge_qs,0) as converge_qs,
        IFNULL(f2.int_diff*f2.converge_qs,0) as int_in_current_month,
        IFNULL((SELECT SUM(gross_premium*quota_share) FROM `farmers.premium` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) as premium,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers.rmd` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) AS ceded_RMD,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers.partial_surrender` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) AS ceded_partial,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers.other` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) AS ceded_free_wd,
        IFNULL((SELECT SUM(net_amount) FROM `farmers.cancellation` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) AS ceded_cancellation,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers.full_surrender` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) AS full_surrenders,
        IFNULL((SELECT SUM(net_amount) FROM `farmers.death_claims` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) AS death_claim,
            IFNULL((SELECT SUM(diff * quota_share) AS total
                FROM `farmers.combined_gl`
                WHERE set_month = "{month}"
                AND policy_id = f2.mpolicy
                AND account_number = '1-C00-4650-101'
                AND description IN (
                    'Annuity Regular Distribution',
                    'Annuity RMD',
                    'Annuity Partial Surrender',
                    'Annuity Full Surrender'
                ) 
                GROUP by policy_id ) ,0) as market_value_adjustment,

            IFNULL((SELECT SUM(credit_amount * quota_share) AS total
            FROM `farmers.combined_gl`
            WHERE set_month = "{month}"
            AND policy_id = f2.mpolicy
            AND account_number = '1-C00-4650-101'
            AND description IN (
                'Annuity Regular Distribution',
                'Annuity RMD',
                'Annuity Partial Surrender',
                'Annuity Full Surrender'
            )
            GROUP by policy_id ) ,0) as surrender_charge,
        
        1 as dropped_policy_check,
        0 as new_policy_check
        FROM `farmers.seriatim_new` f2
        WHERE f2.current_status ='Active' AND f2.set_month = "{get_previous_month(month)}" 
        AND f2.mpolicy NOT IN (SELECT mpolicy FROM `farmers.seriatim_new` WHERE set_month = "{month}" AND current_status='Active') 
        and f2.mpolicy NOT IN (select policy_number FROM death_list) 
        AND f2.mpolicy NOT IN (select policy_number from `farmers.last_pending_claims` WHERE set_month = "{month}")


        ORDER BY policy_number;
        '''
    elif product =='fia':
        query = f'''
        
        ################################################
        #Re-useing the MYGA AVRF query.

        #DECLARE month STRING DEFAULT "202508";

        #Part 1 inforce policies

        #STARTS HERE

        #-------------------------------------------------------------#
        #current inforce policies takes all active policies from prev month and still active in current

        WITH death_list as (
        #policy claims are always delayed. This CTE query will find the latest inforce set_month for died policies,
        select policy_number, (SELECT max(set_month) from `farmers_fia.seriatim`  WHERE mpolicy = d.policy_number AND current_status='Active' GROUP by mpolicy) as set_month, d.quotashare, net_amount from `farmers_fia.death_claims` d WHERE set_month = "{month}"
        )

        SELECT 
        "{month}" as set_month,
        f.mpolicy as policy_number, 
        DATE(f.missdt) as issue_date,
        f.mage as issue_age,
        f.missuest as issue_state,
        IFNULL(f.mcurrbal*converge_qs,0) as beginning_av,
        IFNULL(f1.mcurrbal*converge_qs,0) as end_av,  
        IFNULL(f.converge_qs,0) as converge_qs,
        IFNULL(f1.int_diff*converge_qs,0) as int_in_current_month,
        IFNULL((SELECT SUM(gross_premium*quota_share) FROM `farmers_fia.premium` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) as premium,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers_fia.rmd` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) AS ceded_RMD,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers_fia.partial_surrender` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) AS ceded_partial,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers_fia.other` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) AS ceded_free_wd,
        IFNULL((SELECT SUM(net_withdrawal) FROM `farmers_fia.cancellation` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) AS ceded_cancellation,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers_fia.full_surrender` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) AS full_surrenders,
        IFNULL((SELECT SUM(net_amount) FROM `farmers_fia.death_claims` WHERE set_month = "{month}" AND f.mpolicy = policy_number),0) AS death_claim,
        IFNULL((SELECT SUM(diff * quota_share) AS total
            FROM `farmers.combined_gl`
            WHERE set_month = "{month}"
            AND policy_id = f.mpolicy
            AND account_number = '1-C00-4650-101'
            AND description IN (
                'Annuity Regular Distribution',
                'Annuity RMD',
                'Annuity Partial Surrender',
                'Annuity Full Surrender'
            ) 
            GROUP by policy_id ) ,0) as market_value_adjustment,
            IFNULL((SELECT SUM(credit_amount * quota_share) AS total
            FROM `farmers.combined_gl`
            WHERE set_month = "{month}"
            AND policy_id = f.mpolicy
            AND account_number = '1-C00-4650-101'
            AND description IN (
                'Annuity Regular Distribution',
                'Annuity RMD',
                'Annuity Partial Surrender',
                'Annuity Full Surrender'
            )
            GROUP by policy_id ) ,0) as surrender_charge,

        0 as dropped_policy_check,
        0 as new_policy_check
        FROM `farmers_fia.seriatim` f
        LEFT JOIN (
            SELECT 
            f1.mpolicy,
            f1.set_month,
            f1.mcurrbal,
            f1.int_diff,
            f1.mschg,
            f1.current_status,
            f1.spousal_cont
            FROM `farmers_fia.seriatim` f1
            WHERE f1.set_month = "{month}"
        ) f1 ON f.mpolicy = f1.mpolicy
        WHERE f.set_month = "{get_previous_month(month)}" AND f1.current_status ='Active' AND f1.spousal_cont = 0 AND f.converge_qs >0

        UNION ALL
        #new policies checks by listing policies exists current month don't exist prev month
        SELECT 
        f3.set_month,
        f3.mpolicy as policy_number, 
        DATE(f3.missdt) as issue_date,
        f3.mage as issue_age,
        f3.missuest as issue_state,
        0 as beginning_av,
        IFNULL(f3.mcurrbal*converge_qs,0) as end_av, 
        IFNULL(f3.converge_qs,0) as converge_qs,
        IFNULL(f3.mint*converge_qs,0) as int_in_current_month,
        IFNULL((SELECT SUM(gross_premium*quota_share) FROM `farmers_fia.premium` WHERE set_month = "{month}" AND f3.mpolicy = policy_number),0) as premium,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers_fia.rmd` WHERE set_month = "{month}" AND f3.mpolicy = policy_number),0) AS ceded_RMD,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers_fia.partial_surrender` WHERE set_month = "{month}" AND f3.mpolicy = policy_number),0) AS ceded_partial,
            
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers_fia.other` WHERE set_month = "{month}" AND f3.mpolicy = policy_number),0) AS ceded_free_wd,
        IFNULL((SELECT SUM(net_withdrawal) FROM `farmers_fia.cancellation` WHERE set_month = "{month}" AND f3.mpolicy = policy_number),0) AS ceded_cancellation,

        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers_fia.full_surrender` WHERE set_month = "{month}" AND f3.mpolicy = policy_number),0) AS full_surrenders,
        0 AS death_claim,

        IFNULL((SELECT SUM(diff * quota_share) AS total
            FROM `farmers.combined_gl`
            WHERE set_month = "{month}"
            AND policy_id = f3.mpolicy
            AND account_number = '1-C00-4650-102'
            AND description IN (
                'Annuity Regular Distribution',
                'Annuity RMD',
                'Annuity Partial Surrender',
                'Annuity Full Surrender'
            ) 
            GROUP by policy_id ) ,0) as market_value_adjustment,
        IFNULL((SELECT SUM(credit_amount * quota_share) AS total
            FROM `farmers.combined_gl`
            WHERE set_month = "{month}"
            AND policy_id = f3.mpolicy
            AND account_number = '1-C00-5100-102'
            AND description IN (
                'Annuity Regular Distribution',
                'Annuity RMD',
                'Annuity Partial Surrender',
                'Annuity Full Surrender'
            )
            GROUP by policy_id ) ,0) as surrender_charge,
        0 as dropped_policy_check,
        1 as new_policy_check
        FROM `farmers_fia.seriatim` f3
        WHERE f3.set_month = "{month}" AND f3.converge_qs >0 AND f3.mpolicy NOT IN (SELECT mpolicy FROM `farmers_fia.seriatim` WHERE set_month = "{get_previous_month(month)}")


        UNION ALL

        #Death only from death list

        SELECT 
        f4.set_month,
        f4.policy_number, 
        (SELECT DATE(missdt) FROM `farmers_fia.seriatim` WHERE mpolicy = f4.policy_number and set_month = f4.set_month) as issue_date,
        (SELECT mage FROM `farmers_fia.seriatim` WHERE mpolicy = f4.policy_number and set_month = f4.set_month) as issue_age,
        (SELECT missuest FROM `farmers_fia.seriatim` WHERE mpolicy = f4.policy_number and set_month = f4.set_month) as issue_state,
        IFNULL((SELECT mcurrbal*converge_qs FROM `farmers_fia.seriatim` WHERE mpolicy = f4.policy_number and set_month = f4.set_month),0) as beginning_av,
        0 as end_av,
        IFNULL(f4.quotashare,0) as converge_qs,
        0 as int_in_current_month,
        0 as premium,
        0 AS ceded_RMD,
        0 AS ceded_partial,
        0 AS ceded_free_wd,
        0 AS ceded_cancellation,
        0 as full_surrender,
        IFNULL(f4.net_amount*f4.quotashare,0) as death_claim,
        0 as market_value_adjustment,
        0 as surrender_charge,
        1 as dropped_policy_check,
        0 as new_policy_check
        FROM death_list as f4 WHERE f4.quotashare >0


        UNION ALL
        #DROPPED POLICIES STARTS HERE
        #-----------------------------------------------------------------------------------------------------------------------------------# only surrender and dropped policies   
        SELECT 
        "{month}" as set_month,
        f2.mpolicy as policy_number, 
        DATE(f2.missdt) as issue_date,
        f2.mage as issue_age,
        f2.missuest as issue_state,
        IFNULL(f2.mcurrbal*f2.converge_qs,0) as beginning_av,
        0 as end_av,  
        IFNULL(f2.converge_qs,0) as converge_qs,
        IFNULL(f2.int_diff*f2.converge_qs,0) as int_in_current_month,
        IFNULL((SELECT SUM(gross_premium*quota_share) FROM `farmers_fia.premium` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) as premium,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers_fia.rmd` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) AS ceded_RMD,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers_fia.partial_surrender` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) AS ceded_partial,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers_fia.other` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) AS ceded_free_wd,
        IFNULL((SELECT SUM(net_withdrawal) FROM `farmers_fia.cancellation` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) AS ceded_cancellation,
        IFNULL((SELECT SUM(av_withdrawn*quota_share) FROM `farmers_fia.full_surrender` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) AS full_surrenders,
        IFNULL((SELECT SUM(net_amount) FROM `farmers_fia.death_claims` WHERE set_month = "{month}" AND f2.mpolicy = policy_number),0) AS death_claim,
            IFNULL((SELECT SUM(diff * quota_share) AS total
                FROM `farmers.combined_gl`
                WHERE set_month = "{month}"
                AND policy_id = f2.mpolicy
                AND account_number = '1-C00-4650-102'
                AND description IN (
                    'Annuity Regular Distribution',
                    'Annuity RMD',
                    'Annuity Partial Surrender',
                    'Annuity Full Surrender'
                ) 
                GROUP by policy_id ) ,0) as market_value_adjustment,

            IFNULL((SELECT SUM(credit_amount * quota_share) AS total
            FROM `farmers.combined_gl`
            WHERE set_month = "{month}"
            AND policy_id = f2.mpolicy
            AND account_number = '1-C00-5100-102'
            AND description IN (
                'Annuity Regular Distribution',
                'Annuity RMD',
                'Annuity Partial Surrender',
                'Annuity Full Surrender'
            )
            GROUP by policy_id ) ,0) as surrender_charge,
        
        1 as dropped_policy_check,
        0 as new_policy_check
        FROM `farmers_fia.seriatim` f2
        WHERE f2.current_status='Active' AND f2.set_month = "{get_previous_month(month)}" AND f2.mpolicy NOT IN (SELECT mpolicy FROM `farmers_fia.seriatim` WHERE set_month = "{month}" AND current_status='Active') and f2.mpolicy NOT IN (select policy_number FROM death_list) AND f2.mpolicy NOT IN (select policy_number from `farmers_fia.last_pending_claims` WHERE set_month = "{month}")

        ORDER BY policy_number;
        '''  
    return query

# ---------------------------------------------------------------------------------------------------------------
# Pending death claims (IBNP) - added 2026-11-13 at the user's request (archive: farmers_avrf_11132026.py).
#  1. A policy's AV goes to 0 when Farmers is notified of the death. If the claim is paid that month it is in
#     death_claims; if not, it is on the 'Pending' tab (= <ds>.last_pending_claims). Policies newly pending this month
#     used to be left out of the AVRF; they are now added as dropped rows with the IBNP amount as their outflow,
#     and every row carries death_status (Death paid / Pending death (IBNP)).
#  2. IBNP roll: last month's pending (Converge share) -> this month's, with claims paid, new claims and the interest
#     accrued (a death claim payment is a little above the pending amount because of interest on the claim).
# Converge share: pending = converge_claim_amount (claim x Q/S on the tab); paid = death_claims.net_amount x quotashare.
# ---------------------------------------------------------------------------------------------------------------
def _ds(product):
    return "farmers" if product == "myga" else "farmers_fia"


def _pending_sql(ds, month):
    qs = "COALESCE(converge_qs, quota_share)" if ds == "farmers" else "converge_qs"
    return f"""SELECT policy_number, ANY_VALUE(claim_number) claim_number, ANY_VALUE(DATE(date_of_death)) date_of_death,
                      ANY_VALUE(DATE(reported_date)) reported_date, MAX({qs}) qs, SUM(claim_amount) claim_amount,
                      SUM(COALESCE(converge_claim_amount, claim_amount * {qs})) ibnp
               FROM `{ds}.last_pending_claims` WHERE CAST(set_month AS STRING) = "{month}" GROUP BY 1"""


def pending_death_rows(set_month, product, columns):
    """Policies active last month, not active this month, not paid as a death this month, and on this month's
    pending list: their AV moved to IBNP. Same column layout as the AVRF query, plus pending_death_ibnp."""
    ds, prev = _ds(product), get_previous_month(set_month)
    ser = "`farmers.seriatim_new`" if product == "myga" else "`farmers_fia.seriatim`"
    q = f"""
    WITH pend AS ({_pending_sql(ds, set_month)})
    SELECT "{set_month}" AS set_month, f2.mpolicy AS policy_number, DATE(f2.missdt) AS issue_date, f2.mage AS issue_age,
           f2.missuest AS issue_state, IFNULL(f2.mcurrbal * f2.converge_qs, 0) AS beginning_av, 0 AS end_av,
           IFNULL(f2.converge_qs, 0) AS converge, IFNULL(f2.int_diff * f2.converge_qs, 0) AS int_in_current_month,
           pend.ibnp AS pending_death_ibnp
    FROM {ser} f2 JOIN pend ON pend.policy_number = f2.mpolicy
    WHERE f2.set_month = "{prev}" AND f2.current_status = 'Active'
      AND f2.mpolicy NOT IN (SELECT mpolicy FROM {ser} WHERE set_month = "{set_month}" AND current_status = 'Active')
      AND f2.mpolicy NOT IN (SELECT policy_number FROM `{ds}.death_claims` WHERE set_month = "{set_month}")"""
    df = client.query(q).to_dataframe()
    for c in columns:
        if c not in df:
            df[c] = 0
    df["dropped_policy_check"] = 1
    return df[columns + ["pending_death_ibnp"]]


def ibnp_roll(set_month, product):
    """Per policy: last month's IBNP, this month's IBNP, the claim paid this month, status and interest; and a summary."""
    ds, prev = _ds(product), get_previous_month(set_month)
    q = f"""
    WITH p AS ({_pending_sql(ds, prev)}), c AS ({_pending_sql(ds, set_month)}),
    d AS (SELECT policy_number, SUM(net_amount * quotashare) paid
          FROM `{ds}.death_claims` WHERE set_month = "{set_month}" GROUP BY 1)
    SELECT COALESCE(p.policy_number, c.policy_number, d.policy_number) AS policy_number,
           COALESCE(c.claim_number, p.claim_number) AS claim_number, COALESCE(c.date_of_death, p.date_of_death) AS date_of_death,
           COALESCE(c.reported_date, p.reported_date) AS reported_date, COALESCE(c.qs, p.qs) AS quota_share,
           IFNULL(p.ibnp, 0) AS prior_ibnp, IFNULL(c.ibnp, 0) AS current_ibnp, IFNULL(d.paid, 0) AS paid_claim,
           p.policy_number IS NOT NULL AS in_prior, c.policy_number IS NOT NULL AS in_current, d.policy_number IS NOT NULL AS paid
    FROM p FULL OUTER JOIN c USING (policy_number) FULL OUTER JOIN d USING (policy_number)
    ORDER BY 1"""
    r = client.query(q).to_dataframe()

    def status(x):
        if x.in_prior and x.paid and not x.in_current: return "Paid - released from IBNP"
        if x.in_prior and x.in_current: return "Still pending" + (" (partly paid)" if x.paid else "")
        if not x.in_prior and x.in_current: return "New pending" + (" (partly paid)" if x.paid else "")
        if x.in_prior and not x.in_current: return "Removed without payment - review"
        return "Paid in the month, never pending"
    r["status"] = r.apply(status, axis=1) if len(r) else pd.Series(dtype="object")
    r["status"] = r["status"].astype(str)
    # a claim removed without payment is usually a spousal continuation: the policy is back in force this month
    removed = r.status.str.startswith("Removed")
    if removed.any():
        ser = "`farmers.seriatim_new`" if product == "myga" else "`farmers_fia.seriatim`"
        cols = [f.name for f in client.get_table(ser.strip("`")).schema]
        if "spousal_cont" in cols:
            ids = "', '".join(r.loc[removed, "policy_number"])
            back = client.query(f"""SELECT mpolicy FROM {ser} WHERE set_month = "{set_month}" AND current_status = 'Active'
                                    AND IFNULL(spousal_cont, 0) <> 0 AND mpolicy IN ('{ids}')""").to_dataframe()
            r.loc[removed & r.policy_number.isin(back.mpolicy), "status"] = "Removed - spousal continuation (back in force)"
    paid_rel = r.status.eq("Paid - released from IBNP")
    still = r.status.str.startswith("Still pending")
    # interest: on a paid claim = payment - last month's pending; on a claim still pending = growth of the pending amount
    r["interest"] = 0.0
    r.loc[paid_rel, "interest"] = r.paid_claim - r.prior_ibnp
    r.loc[still, "interest"] = r.current_ibnp - r.prior_ibnp + r.paid_claim
    r["interest_pct_month"] = (r.interest / r.prior_ibnp).where(r.prior_ibnp > 0)
    r["interest_pct_annual"] = r.interest_pct_month * 12
    new = r.status.str.startswith("New pending")
    rows = [("IBNP at end of " + prev, r.prior_ibnp.sum()),
            ("+ new pending claims", r.loc[new, "current_ibnp"].sum()),
            ("+ interest on claims still pending", r.loc[still, "interest"].sum()),
            ("- released: claims paid", -r.loc[paid_rel, "prior_ibnp"].sum()),
            ("- removed: spousal continuation, back in force", -r.loc[r.status.str.contains("spousal"), "prior_ibnp"].sum()),
            ("- removed without payment (review)", -r.loc[r.status.eq("Removed without payment - review"), "prior_ibnp"].sum()),
            ("- paid out of claims still pending", -r.loc[still, "paid_claim"].sum())]
    rolled = sum(v for _, v in rows)
    rows += [("IBNP at end of " + set_month + " (rolled)", rolled),
             ("IBNP at end of " + set_month + " (pending list)", r.current_ibnp.sum()),
             ("Difference (should be 0)", r.current_ibnp.sum() - rolled),
             ("Death claims paid this month", r.paid_claim.sum()),
             ("  interest paid over last month's pending", r.loc[paid_rel, "interest"].sum()),
             ("  paid in the month, never pending", r.loc[r.status.str.startswith("Paid in the month"), "paid_claim"].sum())]
    summary = pd.DataFrame(rows, columns=["item", "converge_amount"])
    return r.drop(columns=["in_prior", "in_current", "paid"]), summary


def _add_ibnp(result, set_month, product, columns, roll):
    """Append the newly pending policies, add pending_death_ibnp and death_status to every row."""
    extra = pending_death_rows(set_month, product, columns)
    result = result.copy()
    result["pending_death_ibnp"] = 0.0
    result = pd.concat([result, extra], ignore_index=True) if len(extra) else result
    pend_now = set(roll.loc[roll.current_ibnp != 0, "policy_number"])
    pend_prior = set(roll.loc[roll.prior_ibnp != 0, "policy_number"])
    result["death_status"] = ""
    result.loc[result.policy_number.isin(pend_now), "death_status"] = "Pending death (IBNP)"
    paid = result.death_claim != 0
    result.loc[paid, "death_status"] = "Death paid"
    # paid this month but already pending last month: the AV moved to IBNP earlier; explained in the IBNP Roll tab
    result.loc[paid & result.policy_number.isin(pend_prior), "death_status"] = "Death paid from IBNP - see IBNP Roll"
    return result


# ---------------------------------------------------------------------------------------------------------------
# IBNP tab checks - added 2026-12-10 at the user's request (archive: farmers_avrf_12102026.py).
# The IBNP roll above starts from our own copy of last month's Pending tab, so its beginning always equals last
# month's ending. Farmers' own IBNP roll (IBNP tab of 'AV Roll Forward YYYY-MM*.xlsx' in 01_Received, read only)
# was never compared. Checks, by plan and total, gross and Converge share:
#  1. Farmers' beginning IBNP this month vs Farmers' ending IBNP last month (Shidan, 2026-12-10).
#  2. Farmers' ending IBNP (Converge total) vs this month's Pending tab (<ds>.last_pending_claims).
#  3. Farmers' own check: rolled ending vs the line under it (their pending listing).
#  4. Policies with more than one claim row on the Pending tab (e.g. 23983F in 202609-202610, counted twice).
# Any |difference| > 0.05 is flagged REVIEW.
# ---------------------------------------------------------------------------------------------------------------
SETTLE_ROOT = r"I:\New Structure\Actuarial New\Settlements"


def _ibnp_tab(month):
    """Read Farmers' IBNP tab for a month -> {(basis, product, plan): {'begin','end','listing'}}; None if no file/tab."""
    import glob, os, openpyxl
    folder = os.path.join(SETTLE_ROOT, month[:4], month, "Farmers", "01_Received")
    files = sorted(glob.glob(os.path.join(folder, f"AV Roll Forward {month[:4]}-{month[4:]}*.xlsx")))
    if not files:
        return None
    wb = openpyxl.load_workbook(files[-1], read_only=True, data_only=True)
    if "IBNP" not in wb.sheetnames:
        wb.close()
        return None
    rows = [list(r) for r in wb["IBNP"].iter_rows(max_col=25, values_only=True)]
    wb.close()
    out, basis, plans, last = {}, None, None, None
    for r in rows:
        r = r + [None] * (25 - len(r))
        if r[3] in ("Gross", "Ceded"):
            basis, plans = ("Gross" if r[3] == "Gross" else "Converge"), None
            continue
        if basis and plans is None and any(isinstance(v, str) and v.strip() == "Total" for v in r):
            plans, prod = {}, "MYGA"
            for i, v in enumerate(r):
                if isinstance(v, str) and v.strip():
                    plans[i] = (prod, v.strip())
                    if v.strip() == "Total":
                        prod = "FIA"
            continue
        if not plans:
            continue
        if not any(isinstance(v, (int, float)) for v in r[3:]):
            continue                              # blank spacer row
        label = str(r[2] or "").strip()
        key = {"Values at the Beginning of the Month": "begin", "Values at the End of the Month": "end"}.get(label)
        if key is None and label == "" and last == "end":
            key = "listing"                       # unlabeled line right under the ending = Farmers' listing check
        if key:
            for i, (prod, plan) in plans.items():
                out.setdefault((basis, prod, plan), {})[key] = float(r[i] or 0)
            last = key
        elif label:
            last = None
    return out


def ibnp_tab_check(set_month, product, roll):
    prod = "MYGA" if product == "myga" else "FIA"
    ds, prev = _ds(product), get_previous_month(set_month)
    cur, pri = _ibnp_tab(set_month), _ibnp_tab(prev)
    rows = []

    def add(check, basis, plan, farmers, other, other_label):
        d = None if farmers is None or other is None else round(other - farmers, 2)
        rows.append({"check": check, "basis": basis, "plan": plan, "farmers_value": farmers, "compared_to": other_label,
                     "compared_value": other, "difference": d,
                     "flag": "n/a" if d is None else ("REVIEW" if abs(d) > 0.05 else "ok")})

    if cur is None:
        add("IBNP tab not found for " + set_month, "", "", None, None, "")
    else:
        keys = [k for k in cur if k[1] == prod]
        for basis, _, plan in keys:
            v = cur[(basis, prod, plan)]
            p = (pri or {}).get((basis, prod, plan), {})
            add(f"1. Beginning {set_month} vs ending {prev} (IBNP tab)", basis, plan, v.get("begin"), p.get("end"),
                f"Farmers ending {prev}" if pri else f"no IBNP tab for {prev}")
        tot = cur.get(("Converge", prod, "Total"), {})
        add(f"2. Ending {set_month} vs Pending tab", "Converge", "Total", tot.get("end"),
            round(float(roll.current_ibnp.sum()), 6), "Pending tab (last_pending_claims)")
        for basis, _, plan in keys:
            v = cur[(basis, prod, plan)]
            if "listing" in v:
                add(f"3. Farmers self-check {set_month}: rolled ending vs listing", basis, plan, v.get("end"),
                    v.get("listing"), "Farmers listing line")
    dup = client.query(f"""SELECT policy_number, COUNT(*) n_rows, COUNT(DISTINCT claim_number) n_claims,
                                  SUM(claim_amount) claim_amount
                           FROM `{ds}.last_pending_claims` WHERE CAST(set_month AS STRING) = "{set_month}"
                           GROUP BY 1 HAVING COUNT(*) > 1 ORDER BY 1""").to_dataframe()
    for x in dup.itertuples():
        rows.append({"check": f"4. Policy on Pending tab more than once ({set_month})", "basis": "Gross",
                     "plan": x.policy_number, "farmers_value": float(x.claim_amount), "compared_to":
                     f"{x.n_rows} rows / {x.n_claims} claim numbers - confirm not a duplicate",
                     "compared_value": None, "difference": None, "flag": "REVIEW"})
    out = pd.DataFrame(rows)
    flagged = out[out.flag.eq("REVIEW")]
    print(f"IBNP tab check {prod} {set_month}: {len(flagged)} item(s) to review")
    if len(flagged):
        print(flagged[["check", "basis", "plan", "difference"]].to_string(index=False))
    return out


def _write(result, roll, summary, path, tab_check=None):
    with pd.ExcelWriter(path) as xw:
        result.to_excel(xw, sheet_name="Sheet1", index=False)       # AVRF detail (same sheet name as before)
        summary.to_excel(xw, sheet_name="IBNP Roll Summary", index=False)
        roll.to_excel(xw, sheet_name="IBNP Roll", index=False)
        if tab_check is not None:
            tab_check.to_excel(xw, sheet_name="IBNP Tab Check", index=False)


def run_avrf_analysis(set_month, product):

    print(f"AVRF analysis for {product} starting for set_month {set_month}")

    CREDS = os.environ['GOOGLE_APPLICATION_CREDENTIALS']
    client = bigquery.Client.from_service_account_json(
        json_credentials_path=CREDS)
    columns = ['set_month', 'policy_number', 'issue_date', 'issue_age', 'issue_state', 
            'beginning_av', 'end_av', 'converge', 'int_in_current_month', 
            'premium', 
            'ceded_RMD', 'ceded_partial', 'ceded_free_wd', 
            'ceded_cancellation', 'full_surrenders', 'death_claim', 'market_value_adjustment', 'surrender_charge', 
            'dropped_policy_check', 'new_policy_check']
    if product == 'myga':
        query =  create_query(set_month, 'myga')
        result = client.query(query)

            # Extract the rows from the query result and convert it to a list of tuples
        data = [tuple(row) for row in result]  # Assuming each row is iterable

        avrf_result = pd.DataFrame(data, columns=columns)
        roll, summary = ibnp_roll(set_month, 'myga')
        avrf_result = _add_ibnp(avrf_result, set_month, 'myga', columns, roll)

        # 2026-12-08, user rules (archive farmers_avrf_12082026.py):
        # 1) dropped (surrendered) rows come from the PRIOR month's seriatim row, so int_in_current_month there is the
        #    prior month's interest, already inside beginning_av (= prior EOP AV) - not added again. Death / pending-death
        #    rows are left as before. What remains is the partial interest credited in the month up to the surrender date.
        # 2) MVA and surrender charge are already inside the gross withdrawal amount - they reduce the payment, not the AV,
        #    so they are not an extra outflow (outflow = RMD .. death claim, columns 10:16, same as FIA).
        surr_drop = ((avrf_result['dropped_policy_check'] == 1) & (avrf_result['death_claim'] == 0)
                     & (avrf_result['pending_death_ibnp'] == 0))
        avrf_result['inflow'] = (avrf_result['int_in_current_month'].where(~surr_drop, 0)
                                 + avrf_result['beginning_av'] - avrf_result['premium'])
        avrf_result['outflow'] = avrf_result.iloc[:,10:16].sum(axis=1) + avrf_result['pending_death_ibnp']
        avrf_result['exp_av'] = avrf_result['inflow']-avrf_result['outflow']
        avrf_result['diff'] = avrf_result['end_av']-avrf_result['exp_av']

        _write(avrf_result, roll, summary, 'Query Results/AVRF/Farmers_AVRF_'+str(set_month)+'.xlsx',
               ibnp_tab_check(set_month, 'myga', roll))
        print('exported AVRF result')
    elif product =='fia':


        farmers_fia_avrf_query= create_query(set_month, 'fia')
        result = client.query(farmers_fia_avrf_query)

        fia_avrf_result = pd.DataFrame()
            # Extract the rows from the query result and convert it to a list of tuples
        data = [tuple(row) for row in result]  # Assuming each row is iterable

    
        fia_avrf_result = pd.DataFrame(data, columns=columns)
        roll, summary = ibnp_roll(set_month, 'fia')
        fia_avrf_result = _add_ibnp(fia_avrf_result, set_month, 'fia', columns, roll)

        fia_avrf_result['inflow'] = fia_avrf_result['int_in_current_month']+fia_avrf_result['beginning_av']-fia_avrf_result['premium']
        fia_avrf_result['outflow'] = fia_avrf_result.iloc[:,10:16].sum(axis=1) + fia_avrf_result['pending_death_ibnp']
        fia_avrf_result['exp_av'] = fia_avrf_result['inflow']-fia_avrf_result['outflow']
        fia_avrf_result['diff'] = fia_avrf_result['end_av']-fia_avrf_result['exp_av']

        _write(fia_avrf_result, roll, summary, 'Query Results/AVRF/Farmers_FIA_AVRF_'+str(set_month)+'.xlsx',
               ibnp_tab_check(set_month, 'fia', roll))
        print('exported AVRF result')