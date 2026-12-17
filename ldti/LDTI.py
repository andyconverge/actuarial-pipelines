import os
import pandas as pd
from datetime import datetime
from google.cloud import bigquery


CREDS = os.environ['GOOGLE_APPLICATION_CREDENTIALS']
client = bigquery.Client.from_service_account_json(json_credentials_path=CREDS)



def silac_av_query(product):
    return f'''
        WITH total_av_split AS (
            SELECT DISTINCT 
                p.policynumber,
                totalpolicyav,
                p.plan,
                converge,
                sv.set_month
            FROM `denali.seriatim_values` sv
            JOIN `denali.policy` p 
                ON sv.policynumber = p.policynumber 
               AND p.set_month = sv.set_month
            WHERE p.set_month >= "202401"
              AND p.policynumber LIKE '{product}'
        )
        SELECT 
          set_month,
          plan,
          SUM(totalpolicyav * converge) AS net_av
        FROM total_av_split
        GROUP BY set_month, plan
        ORDER BY set_month, plan;
    '''

def myga_av_query (client):
    return f'''
    select set_month, term, count(policy_number) as ct, SUM(eom_fund_value*0.95) as net_fund_value from `{client}.seriatim`
group by set_month, term
ORDER by set_month, term;
    '''

def silac_query_adjust(policy_type):
    query =f'''
    WITH
    min_set_month AS (
      SELECT
      distinct
        policynumber,
        MIN(set_month) AS first_set_month,
        MIN(LEFT(reported_date,4)) as report_year,
      FROM `denali.policy`
      WHERE policynumber like '{policy_type}'
      GROUP BY policynumber
    ),
    inforce_list as (
      select sv.set_month, LEFT(p.reported_date,4) as report_year, count(distinct sv.policynumber) as ct_inforce from `denali.seriatim_values` sv
      JOIN `denali.policy` p ON p.policynumber = sv.policynumber AND sv.set_month = p.set_month and sv.creditstrategy = p.creditstrategy
      WHERE sv.policynumber like '{policy_type}' and totalpolicyav > 0
      GROUP by sv.set_month, LEFT(p.reported_date,4) 
      ORDER by sv.set_month, report_year
    )

    SELECT
      i.set_month,
      CAST(i.report_year as INT64) as report_year,
      i.ct_inforce,
      COUNT(m.policynumber) AS new_issued_policies
    FROM inforce_list i
    LEFT JOIN min_set_month m
      ON m.first_set_month = i.set_month AND m.report_year = i.report_year
    GROUP BY i.set_month, i.report_year, i.ct_inforce
    ORDER BY i.set_month, i.report_year;

    '''
    return query

def acl_myga_query():
    acl_myga_query ='''
           WITH min_set_month AS (
              SELECT
                sv.policy_number,
                MIN(set_month) AS first_set_month,
                LEFT(p.reported_date, 4) as report_year
              FROM `aclico.seriatim_values` sv
              JOIN `aclico.policy` p ON sv.policy_number = p.policy_number
              GROUP BY sv.policy_number, report_year
            ),
            inforce_list AS (
              SELECT
                sv.set_month,
                LEFT(p.reported_date, 4) as report_year,
                COUNT(DISTINCT sv.policy_number) AS ct_inforce
              FROM `aclico.seriatim_values` sv
              JOIN `aclico.policy` p ON sv.policy_number = p.policy_number
              WHERE sv.fund_value > 0 
              GROUP BY sv.set_month, report_year
            )
    
            SELECT
              i.set_month,
              i.report_year,
              i.ct_inforce,
              COUNT(m.policy_number) AS new_issued_policies
            FROM inforce_list i
            LEFT JOIN min_set_month m
              ON m.first_set_month = i.set_month AND m.report_year = i.report_year
            GROUP BY i.set_month, i.report_year, i.ct_inforce
            ORDER BY i.set_month, i.report_year;
    '''
    return acl_myga_query

def myga_query_adjust(client_name):
    myga_query = f'''
       WITH min_set_month AS(
          select policy_number, plangroup, MIN(set_month) as first_set_month,
          LEFT(reported_date,4) AS report_year,
          FROM `{client_name}.seriatim`
          GROUP by policy_number, plangroup,report_year
        ),
        inforce_list AS (
          select set_month, plangroup, LEFT(reported_date,4) as report_year, COUNT(distinct policy_number) as ct_inforce
          FROM `{client_name}.seriatim`
          WHERE eom_fund_value>0
          GROUP by set_month, plangroup, report_year
        )
        select i.set_month, i.plangroup, i.report_year,i.ct_inforce, count(m.policy_number) as new_issued_policies
        FROM inforce_list i
        LEFT JOIN min_set_month m
          ON m.first_set_month = i.set_month AND m.report_year = i.report_year AND i.plangroup = m.plangroup
        GROUP BY i.set_month, i.plangroup, i.report_year, i.ct_inforce
        ORDER BY i.set_month, i.plangroup, i.report_year;
    '''
    return myga_query
def farmers_query(product):
    farmers_query = '''
        
WITH min_set_month AS(
          select mpolicy, MIN(set_month) as first_set_month,
          LEFT(reported_date,4) AS report_year,
          FROM `farmers.seriatim_new` 
          WHERE converge_qs>0 and LEFT(mpolicy,1) <> 'R'
          GROUP by mpolicy, report_year
        ),
        inforce_list AS (
         select mpolicy, set_month, LEFT(reported_date,4) AS report_year
          FROM `farmers.seriatim_new` s
          WHERE current_status='Active' AND converge_qs >0 AND LEFT(mpolicy,1) <> 'R' 
        ),
        old_min_set_month AS(
          select policy_number, MIN(set_month) as first_set_month,
          LEFT(reported_date,4) AS report_year
          FROM `farmers.seriatim`
          WHERE quota_share>0
          GROUP by policy_number, report_year
        ),
        old_inforce_list AS (
         select set_month, LEFT(reported_date,4) AS report_year, COUNT(distinct policy_number) as ct_inforce
          FROM `farmers.seriatim`
          WHERE gross_account_value>0 and quota_share>0
          GROUP by set_month,report_year
        )
    
        SELECT il.set_month, il.report_year, count(il.mpolicy) as ct_inforce, (SELECT count(m.mpolicy) from min_set_month m WHERE m.first_set_month = il.set_month AND m.report_year =il.report_year) as new_issued_policies From inforce_list il
          WHERE il.set_month <> '202506' 
        GROUP by il.set_month, il.report_year
  
        UNION ALL
    
        select i.set_month, i.report_year,i.ct_inforce, count(m.policy_number) as new_issued_policies
        FROM old_inforce_list i
        LEFT JOIN old_min_set_month m
          ON m.first_set_month = i.set_month AND m.report_year = i.report_year
        WHERE set_month < "202506"
        GROUP BY i.set_month, i.report_year, i.ct_inforce
        UNION ALL
    
        SELECT 
      sn.set_month,
        CASE 
          WHEN reported_date = sn.set_month THEN LEFT(sn.set_month, 4)   -- new policies use set_month year
          ELSE LEFT(reported_date, 4)                              -- inforce use reported_date year
        END AS report_year,
        SUM(CASE WHEN current_status='Active' THEN 1 ELSE 0 END) AS ct_inforce,
        SUM(CASE WHEN reported_date = sn.set_month THEN 1 ELSE 0 END) AS new_issued_policies,
        
      FROM `farmers.seriatim_new` sn
      WHERE sn.set_month = '202506' and converge_qs >0
        AND current_status = 'Active' 
      GROUP BY set_month, report_year
      ORDER BY set_month, report_year;
    '''

    farmers_fia_query = '''
     WITH min_set_month AS (
              SELECT
                sv.policy_id,
                MIN(set_month) AS first_set_month,
                LEFT(sv.reported_date, 4) as report_year
              FROM `farmers_fia.rsv` sv
              GROUP BY sv.policy_id, report_year
            ),
            inforce_list AS (
              SELECT
                sv.set_month,
                LEFT(sv.reported_date, 4) as report_year,
                COUNT(DISTINCT sv.policy_id) AS ct_inforce
              FROM `farmers_fia.rsv` sv
              WHERE sv.gross_account_value > 0 AND converge_qs>0
              GROUP BY sv.set_month, report_year
            )
    
            SELECT
              i.set_month,
              i.report_year,
              i.ct_inforce,
              COUNT(m.policy_id) AS new_issued_policies
            FROM inforce_list i
            LEFT JOIN min_set_month m
              ON m.first_set_month = i.set_month AND m.report_year = i.report_year
            GROUP BY i.set_month, i.report_year, i.ct_inforce
            ORDER BY i.set_month, i.report_year;
    '''
    return farmers_query if product =='myga' else farmers_fia_query

def life_query_run():
    
    life_premium = '''
        WITH premium_tranche_new as (
        select policyno, gross_premium, set_month, (SELECT MIN(pmdissuedt) from lifetemp.seriatim WHERE policyno = pmdno) as issuedate from lifetemp.premiums 
        )
        SELECT set_month, count(*) as ct, SUM(gross_premium)*0.95 as net_prem,
        CASE WHEN DATE(issuedate) < DATE("2017-09-30") THEN 1
          WHEN DATE(issuedate) BETWEEN DATE("2017-10-01") AND DATE("2018-09-30")  THEN 2
          WHEN DATE(issuedate) BETWEEN DATE("2018-10-01") AND DATE("2020-09-30")  THEN 3
          WHEN DATE(issuedate) BETWEEN DATE("2020-10-01") AND DATE("2022-09-30")  THEN 4
          END tranche_mapping
         from premium_tranche_new
         GROUP by set_month, tranche_mapping
         ORDER by set_month, tranche_mapping;
     '''
     
     # Run the query
    life_premium_result = client.query(life_premium)
    result_iter = life_premium_result.result()
    # Dynamically fetch column names from the first row
    column_names = [field.name for field in result_iter.schema]

    # Convert rows to DataFrame
    rows = [list(row) for row in result_iter]
    df_premium = pd.DataFrame(rows, columns=column_names)


    life_query = '''
    WITH life_tranche AS (
      SELECT 
        sv.pmdno, 
        sv.set_month,
        sv.pbfamt, 
        sv.pmdissuedt AS issue_date, 
        LPAD(sv.pbfrsvcd1, 5, '0') AS pbfrsvcd1,
        CASE 
          WHEN DATE(sv.pmdissuedt) < DATE("2017-09-30") THEN 1
          WHEN DATE(sv.pmdissuedt) BETWEEN DATE("2017-10-01") AND DATE("2018-09-30") THEN 2
          WHEN DATE(sv.pmdissuedt) BETWEEN DATE("2018-10-01") AND DATE("2020-09-30") THEN 3
          WHEN DATE(sv.pmdissuedt) BETWEEN DATE("2020-10-01") AND DATE("2022-09-30") THEN 4
        END AS tranche_mapping,
        v.exhibit,
        CASE 
          WHEN v.exhibit = '5A' THEN sv.pbfamt
          WHEN v.exhibit = '5B' THEN a.total2
        END AS faceamt,
        a.total2
      FROM lifetemp.seriatim sv
      LEFT JOIN lifetemp.annuity a 
        ON a.policyno = sv.pmdno AND a.set_month = sv.set_month
      LEFT JOIN lifetemp.valcode v 
        ON LPAD(sv.pbfrsvcd1, 5, '0') = v.valcode_new
      WHERE v.exhibit IN ('5A', '5B')
    ),
    count_pol AS (
      SELECT 
        s.set_month,
        CASE 
          WHEN DATE(s.pmdissuedt) < DATE("2017-09-30") THEN 1
          WHEN DATE(s.pmdissuedt) BETWEEN DATE("2017-10-01") AND DATE("2018-09-30") THEN 2
          WHEN DATE(s.pmdissuedt) BETWEEN DATE("2018-10-01") AND DATE("2020-09-30") THEN 3
          WHEN DATE(s.pmdissuedt) BETWEEN DATE("2020-10-01") AND DATE("2022-09-30") THEN 4
        END AS tranche_mapping, 
        COUNT(DISTINCT s.pmdno) AS ct
      FROM lifetemp.seriatim s
      LEFT JOIN lifetemp.valcode v 
        ON LPAD(s.pbfrsvcd1, 5, '0') = v.valcode_new
      WHERE v.exhibit IN ('5A', '5B') 
      GROUP BY s.set_month, tranche_mapping
    )
    SELECT 
      l.set_month, 
      l.tranche_mapping, 
      c.ct AS count, 
      SUM(l.faceamt) * 0.95 AS famt
    FROM life_tranche AS l
    LEFT JOIN count_pol c 
      ON c.set_month = l.set_month 
      AND c.tranche_mapping = l.tranche_mapping
    WHERE l.exhibit IN ('5A', '5B')
    GROUP BY l.set_month, l.tranche_mapping, c.ct
    ORDER BY l.set_month, l.tranche_mapping;
    '''


    # Run the life query
    life_query_result = client.query(life_query)
    result_life = life_query_result.result()

    # Dynamically fetch column names from the schema
    column_names = [field.name for field in result_life.schema]

    # Convert rows to DataFrame
    rows = [list(row) for row in result_life]
    df_premium_life = pd.DataFrame(rows, columns=column_names)

    life_claim = '''
    WITH claims_tranche AS (
      SELECT 
        policyno, 
        net_payable, 
        set_month,
        CASE 
          WHEN DATE(issue_date) < DATE("2017-09-30") THEN 1
          WHEN DATE(issue_date) BETWEEN DATE("2017-10-01") AND DATE("2018-09-30") THEN 2
          WHEN DATE(issue_date) BETWEEN DATE("2018-10-01") AND DATE("2020-09-30") THEN 3
          WHEN DATE(issue_date) BETWEEN DATE("2020-10-01") AND DATE("2022-09-30") THEN 4
        END AS tranche_mapping, 
      FROM lifetemp.claims
    )
    SELECT 
      set_month, 
      COUNT(policyno) AS ct,
      tranche_mapping, 
      SUM(net_payable) * 0.95 AS claim_amount
    FROM claims_tranche
    GROUP BY set_month, tranche_mapping
    ORDER BY set_month, tranche_mapping;
    '''

    # Run the claim query
    life_claim_result = client.query(life_claim)
    result_claim = life_claim_result.result()

    # Dynamically fetch column names
    claim_column_names = [field.name for field in result_claim.schema]

    # Convert rows to DataFrame
    claim_rows = [list(row) for row in result_claim]
    df_life_claim = pd.DataFrame(claim_rows, columns=claim_column_names)


    df_merged = pd.merge(df_premium_life, df_premium, 
                         on=["set_month", "tranche_mapping"], how="left")

    df_merged = pd.merge(df_merged, df_life_claim, 
                         on=["set_month", "tranche_mapping"], how="left")

    df_merged = df_merged.rename(columns = {"ct_x" : "prem_ct", "ct_y" : "claim_ct"})
    
    df_merged.to_excel("life_ldti.xlsx", sheet_name='Data', index=False)

def export_to_result (excel_name, df, av_df=None):
    # Create an Excel writer object
    with pd.ExcelWriter(f"{excel_name}.xlsx") as writer:
        #Writing data
        df.to_excel(writer, sheet_name='Data', index=False)
        # Write the first pivot table to the first sheet
        pivot_df = df.pivot_table(
            index='report_year',
            columns='set_month',
            values='new_issued_policies',
            aggfunc ='sum',
            fill_value=0
        )
        #nb new business
        pivot_df.to_excel(writer, sheet_name='NB', index=True)

        # Write the second pivot table to inforce sheet
        inforce_pivot_df = df.pivot_table(
            index='report_year',
            columns='set_month',
            values='ct_inforce',
            aggfunc ='sum',
            fill_value=0
        )
        inforce_pivot_df.to_excel(writer, sheet_name='IF', index=True)
        
        # ➕ NEW — Add AV calculation sheet if provided
        
        if av_df is not None:
            
            av_df.to_excel(writer, sheet_name='AV', index=False)

    print("Data exported successfully :", excel_name)
    
def run_query(query, columns):
    """Runs a query, converts results to a DataFrame, and exports it."""
    result = client.query(query)
    rows = [list(row) for row in result.result()]
    print(rows)
    df = pd.DataFrame(rows, columns=columns)
    return df

def run_av_query(query, product):

    result = client.query(query)
    rows = [list(row) for row in result.result()]
    if product =='myga':
        df = pd.DataFrame(rows, columns=["set_month", "term", "ct", "net_fund_value"])
    if product =='silac':
        df = pd.DataFrame(rows, columns=["set_month", "plan","net_av"])
    return df

def run_query_and_export(query, columns, export_name, av_query=None, product=None):
    df = run_query(query, columns)

    av_df = None
    if av_query is not None and product is not None:
        av_df = run_av_query(av_query, product)

    export_to_result(export_name, df, av_df)
    return df, av_df

def av_query_adjust(client_name):
    # Query for kskj and heartland
    av_query = f"""
        SELECT 
            set_month, 
            term, 
            COUNT(policy_number) AS ct, 
            SUM(eom_fund_value * 0.95) AS net_fund_value
        FROM `{client_name}.seriatim`
        GROUP BY set_month, term
        ORDER BY set_month, term;
    """

    # ACL MyGA query
    acl_myga = """
        SELECT 
            sv.set_month, 
            t.term, 
            COUNT(sv.policy_number) AS ct,
            SUM(sv.fund_value * 
                (CASE 
                    WHEN sv.reins_flag ='P' THEN 0.65 
                    ELSE 0.40 
                 END)) AS net_fund_value
        FROM `aclico.seriatim_values` sv
        JOIN `aclico.term_table` t ON sv.plan = t.plan
        WHERE sv.set_month >= "202401"
        GROUP BY sv.set_month, t.term
        ORDER BY sv.set_month, t.term;
    """
    farmers_myga ="""
        #Farmers MYGA
     SELECT set_month, term,COUNT(mpolicy) AS ct, SUM(mcurrbal*converge_qs) as net_balance from `farmers.seriatim_new`
    GROUP by set_month, term
    ORDER by set_month, term;
    """
    
    farmers_fia = """
        select set_month, plan,COUNT(mpolicy) AS ct, SUM(mcurrbal*converge_qs) as total_av from `farmers_fia.seriatim`
    WHERE current_status='Active' and converge_qs >0
    GROUP by set_month, plan
    ORDER by set_month, plan;

        
    """
    # KSKJ - treaty quota share (Treaty_Terms_Repository Quota_Share tab, by issue date), fixed 2026-11-16
    # (was eom_fund_value * 0.95; archive LDTI_11162026.py):
    #   issued from 2026-10-01: terms 3,4 = 0%; terms 7-10 = 90%;   everything else (incl. terms 5,6) = 50%
    kskj_av = """
        SELECT
            set_month,
            term,
            COUNT(policy_number) AS ct,
            SUM(eom_fund_value * CASE
                WHEN DATE(issue_date) >= '2026-10-01' AND CAST(term AS INT64) IN (3, 4) THEN 0
                WHEN DATE(issue_date) >= '2026-10-01' AND CAST(term AS INT64) BETWEEN 7 AND 10 THEN 0.9
                ELSE 0.5 END) AS net_fund_value
        FROM `kskj.seriatim`
        GROUP BY set_month, term
        ORDER BY set_month, term;
    """
    # Correct conditional return
    if client_name == "kskj":
        return kskj_av
    elif client_name == "heartland":
        return av_query
    elif client_name == "acl_myga":
        return acl_myga
    elif client_name == "farmers_myga":
        return farmers_myga
    elif client_name == "farmers_fia":
        return farmers_fia
    else:
        raise ValueError(f"Unknown client_name: {client_name}")


def denali_teton_count_query(policy_type):
    """
    In-force count + new issued by set_month x report_year.
    policy_type: 'D%' for Denali, 'T%' for Teton.
    report_year = year of first appearance in seriatim_values (not reported_date).
    set_month range: > 202604 up to max available in source.
    """
    return f"""
        WITH first_appearance AS (
            SELECT
                policynumber,
                MIN(set_month) AS first_set_month
            FROM `converge-database.denali.seriatim_values`
            WHERE policynumber LIKE '{policy_type}'
            GROUP BY policynumber
        ),
        inforce_list AS (
            SELECT
                sv.set_month,
                LEFT(f.first_set_month, 4)      AS report_year,
                COUNT(DISTINCT sv.policynumber)  AS ct_inforce
            FROM `converge-database.denali.seriatim_values` sv
            LEFT JOIN first_appearance f ON sv.policynumber = f.policynumber
            WHERE sv.policynumber LIKE '{policy_type}'
              AND SAFE_CAST(sv.totalpolicyav AS FLOAT64) > 0
              AND sv.set_month > '202604'
            GROUP BY sv.set_month, report_year
        ),
        new_issued AS (
            SELECT
                first_set_month              AS set_month,
                LEFT(first_set_month, 4)     AS report_year,
                COUNT(policynumber)          AS new_issued_policies
            FROM first_appearance
            GROUP BY first_set_month, report_year
        )

        SELECT
            i.set_month,
            CAST(i.report_year AS INT64)        AS report_year,
            i.ct_inforce,
            COALESCE(n.new_issued_policies, 0)  AS new_issued_policies
        FROM inforce_list i
        LEFT JOIN new_issued n
            ON n.set_month = i.set_month AND n.report_year = i.report_year
        ORDER BY i.set_month, i.report_year
    """


def main_query_run(client):
    print('Starting LDTI run for :', client)
    heartland_column = ['set_month','plangroup','report_year', 'ct_inforce', 'new_issued_policies']
    new_pol_columns = ['set_month','report_year', 'ct_inforce', 'new_issued_policies']
    if client =='SILAC':
        for i in ['D%', 'T%']:
            fia_query = silac_query_adjust(i)
            print(fia_query)
            av_query = silac_av_query(i)
            print(av_query)
            df, av_df = run_query_and_export(
                query=fia_query,
                columns=new_pol_columns,
                export_name= f"Results/LDTI/silac ldti result_{i}",
                av_query=av_query,
                product="silac"
            )
            
    elif client == 'ACL MYGA':
       print('starting ACL MYGA')
       query = acl_myga_query()
       av_query = av_query_adjust('acl_myga')
       print(query)

       df, av_df = run_query_and_export(
           query=query,
           columns=new_pol_columns,
           export_name= f"Query Results/LDTI/acl_myga_ldti",
           av_query=av_query,
           product="myga"
       )
       
       av_df = run_av_query(av_query, 'myga')
       
       # Re-export everything in one file including AV
       #export_to_result("acl_myga ldti result", df_main, av_df=av_df)
       # test comment
       print("MYGA LDTI/AV Finished")
    elif client =='Heartland':
       print('starting Heartland LDTI')
       query = myga_query_adjust('heartland')
       av_query = av_query_adjust('heartland')
       print(query)
  
       df, av_df = run_query_and_export(
           query=query,
           columns=heartland_column,
           export_name= f"Query Results/LDTI/heartland_ldti",
           av_query=av_query,
           product="myga"
       )
       print("Heartland LDTI Finished")
       
    elif client =='KSKJ':
        print('starting KSKJ LDTI')
        # Main MYGA query
        query = myga_query_adjust('kskj')
        av_query = av_query_adjust('kskj')
        df, av_df = run_query_and_export(
            query=query,
            columns=heartland_column,
            export_name= f"Query Results/LDTI/kskj_ldti",
            av_query=av_query,
            product="myga"
        )

        print("KSKJ LDTI Finished with AV")
    elif client =="ACL Life":
        print('starting ACL Life LDTI')
        query = life_query_run()
        print(query)
        life_query_run()
        print("ACL Life LDTI Finished")
    elif client =='Farmers MYGA':
        print('starting Farmers MYGA')
        query = farmers_query('myga')
        av_query = av_query_adjust('farmers_myga')
        df, av_df = run_query_and_export(
            query=query,
            columns=new_pol_columns,
            export_name= f"Query Results/LDTI/farmers_myga_ldti",
            av_query=av_query,
            product="myga"
        )
        print('Farmers MYGA done')
    elif client =='Farmers FIA':
        print('starting Farmers FIA')
        query = farmers_query('FIA')
        av_query = av_query_adjust('farmers_fia')
        df, av_df = run_query_and_export(
            query=query,
            columns=new_pol_columns,
            export_name= f"Query Results/LDTI/farmers_fia_ldti",
            av_query=av_query,
            product="myga"
        )
        print('Farmers FIA done')
    elif client == 'Denali Teton FIA':
        print('Starting Denali/Teton FIA LDTI')
        for policy_type, label in [('D%', 'Denali'), ('T%', 'Teton')]:
            print(f'  Running {label}...')
            query = denali_teton_count_query(policy_type)
            df = run_query(query, new_pol_columns)
            export_to_result(f"Query Results/LDTI/denali_teton_fia_{label.lower()}_ldti", df)
            print(f'  {label} done')
        print('Denali/Teton FIA LDTI Finished')

#This part is not done. I need to add Account Value calculation on a separate sheet. 
#ADD ACCOUNT VALUE RUN AS WELL and add rest of the clients. If case statement. 
