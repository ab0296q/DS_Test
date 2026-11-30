/* Adapted from SourceTarget.sas: the ODBC extract is replaced by a small
   mock table with the same columns; the second step and the export are the
   author's code, with the output path made relative. */

%macro SourceTarget(input_value, input_value1);

  %let date_var = &input_value;
  %let date_var1 = &input_value1;

  data sourcetarget;
    length information_date txn_date $10 transaction_channel_code $4
           internet_cell_txn_type_code $4 user_number $8 error_code $4
           from_account_number to_account_number $12
           processing_date $10 internet_instruction_number $10
           beneficiary_name $20 origination_code $4 division $6;
    input information_date $ txn_date $ transaction_channel_code $
          internet_cell_txn_type_code $ user_number $ error_code $
          from_account_number $ to_account_number $ amt limit_amt used_amt
          processing_date $ internet_instruction_number $
          beneficiary_name $ origination_code $ division $;
    datalines;
2019-07-01 2019-07-01 INT PAY U001 0000 100200300 400500600 1500.00 5000 1500 2019-07-02 I000001 Acme_Ltd O1 RETAIL
2019-08-15 2019-08-15 CEL XFR U002 0000 100200301 400500601 250.50 2000 250.5 2019-08-16 I000002 J_Smith O2 RETAIL
2019-09-30 2019-09-30 INT PAY U003 0000 100200302 400500602 9800.00 10000 9800 2019-10-01 I000003 BuildCo O1 BUSINESS
2019-11-11 2019-11-11 CEL XFR U001 0000 100200300 400500603 75.25 2000 325.75 2019-11-12 I000004 M_Naidoo O3 RETAIL
2019-12-31 2019-12-31 INT PAY U004 0000 100200304 400500604 430.00 5000 430 2020-01-02 I000005 Utilities O1 RETAIL
;
  run;

  proc sql;
		create table sourcetarget1
			as select *,
				input(from_account_number,32.) as source_account_number,
				input(to_account_number,32.) as target_account_number
			from sourcetarget;
	quit;

	proc export data=sourcetarget1
		outfile="SourceTarget_&date_var..csv"
		dbms=csv
		replace;
	run;
%mend;

%SourceTarget('2019-07-01','2019-12-31');

proc print data=sourcetarget1;
run;
