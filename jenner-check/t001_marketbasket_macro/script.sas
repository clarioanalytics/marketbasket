/*----------------------------------------------------------------------*
 * jenner-check caller for clarioanalytics/marketbasket's mba_macro.sas *
 *                                                                      *
 * The upstream file is a self-contained, self-invoking macro library: *
 * it defines %marketbasket and then calls it at the bottom, driven    *
 * entirely by the %let lib / set / basket_dimension / analysis_unit   *
 * parameters at the top. There is no caller script anywhere in the    *
 * repo to exercise it against, so this bundle supplies one: a small   *
 * synthetic transactional dataset (WORK.baskets, CUSTOMER_ID /        *
 * PRODUCT_ID) shaped to satisfy the macro's expected input, with the  *
 * %let parameters pointed at it. PRODUCT_ID is numeric (SKU-style),   *
 * matching the macro's own doc comment ("product identifier") and     *
 * keeping the macro's internal WHERE clauses (which substitute the    *
 * current analysis-unit value unquoted -- see co_occurance/           *
 * basket_donors below) well-formed SQL. Everything below the          *
 * parameter block is the Clario macro verbatim, byte-for-byte from    *
 * src/mba_macro.sas.                                                  *
 *----------------------------------------------------------------------*/

/* Synthetic market-basket transactions: 10 customers, 6 SKUs.
   101/102/103 (bread/milk/eggs) co-occur often (breakfast basket);
   104/105/106 (wrench/nails/paint) co-occur often (hardware basket).
   Shaped only to exercise the macro's SQL and LIFT/SUPPORT math
   against real co-occurrence patterns -- no real customer data. */
data baskets;
	length CUSTOMER_ID $8;
	input CUSTOMER_ID $ PRODUCT_ID;
	datalines;
C001 101
C001 102
C001 103
C002 101
C002 102
C003 101
C003 102
C003 103
C003 106
C004 104
C004 105
C004 106
C005 104
C005 105
C006 104
C006 106
C006 101
C007 101
C007 103
C008 102
C008 103
C008 106
C009 104
C009 105
C009 106
C009 101
C010 101
C010 102
C010 103
C010 106
;
run;

%let lib = WORK;  *Library Name;
%let set = baskets;  *Dataset Name;
%let basket_dimension = CUSTOMER_ID;  *Basket Dimension Identifier (ie customer id);
%let analysis_unit = PRODUCT_ID;  *Analysis Unit Identifier (ie product id);

*Modifications are seldom required below this point;

*Builds dataset containing distinct analysis units and basket dimension
frequencies for each;
proc sql;
	create table &lib..analysis_unit as
    select
    &analysis_unit,
    count(distinct(&basket_dimension)) as ANALYSIS_UNIT_FREQ
    from &lib..&set
    group by &analysis_unit;
quit;
*Builds dataset containing distinct basket dimensions and analysis unit
frequencies for each;
proc sql;
	create table &lib..basket_dimension as
    select
    &basket_dimension,
    count(&analysis_unit) as &basket_dimension._freq
    from &lib..&set
    group by &basket_dimension;
quit;
*Builds a new dataset containing only those basket dimensions with more
than one distinct analysis unit to accelerate processing;
proc sql;
	create table &lib..&set._reduced as
    select a.&basket_dimension, a.&analysis_unit
    from &lib..&set a, &lib..basket_dimension b
    where a.&basket_dimension = b.&basket_dimension
    and b.&basket_dimension._freq > 1;
quit;
*Creates simple indexes to accelerate processing;
proc datasets library = &lib;
	modify &set._reduced;
    index create &analysis_unit;
    index create &basket_dimension;
quit;
*Defines a macro variable containing a count of distinct basket dimensions;
%let dsid=%sysfunc(open(&lib..basket_dimension,i));
	%let tot_basket_dimensions=%sysfunc(attrn(&dsid,nobs));
%let rc=%sysfunc(close(&dsid));
%put ;%put Count of distinct &basket_dimension: &tot_basket_dimensions;%put ;
*Defines a macro variable containing a count of distinct analysis units;
%let dsid=%sysfunc(open(&lib..analysis_unit,i));
    %let tot_analysis_units=%sysfunc(attrn(&dsid,nobs));
%let rc=%sysfunc(close(&dsid));
%put ;%put Count of distinct &analysis_unit: &tot_analysis_units;%put ;

%macro marketbasket;
	%do analysis_unit_nb = 1 %to &tot_analysis_units;
		%*Defines macro variables containing current iteration analysis unit
          and analysis unit frequency;
        data _null_;
        	set &lib..analysis_unit;
            if _n_ = &analysis_unit_nb then do;
            	call symput ('curr_analysis_unit',compress(&analysis_unit));
            	call symput ('curr_analysis_unit_freq',ANALYSIS_UNIT_FREQ);
            end;
        run;
        %put ;%put >>> Working on analysis unit #&analysis_unit_nb (&curr_analysis_unit);
        options notes;
        %*Builds a new dataset containing all analysis units for basket dimensions
		containing the current analysis unit (aka basket donors);
        proc sql;
        	create table &lib..basket_donors as
            select
            &basket_dimension, &analysis_unit
            from &lib..&set._reduced
            where &basket_dimension in(select
            &basket_dimension from &lib..&set._reduced
            where &analysis_unit = /*"*/&curr_analysis_unit/*"*/);
        quit;
        options nonotes;
        %*Counts frequency of co-occurance between the current analysis unit and
		  all other analysis units;
        proc sql;
        	create table &lib..co_occurance as
            select
            &analysis_unit as ASSOC_ANALYSIS_UNIT,
			count(distinct(&basket_dimension)) as FREQ_CO_OCCUR
            from &lib..basket_donors
            where &analysis_unit ^= /*"*/&curr_analysis_unit/*"*/
            group by &analysis_unit;
        quit;
        %*Adds variables to co_occurance dataset for later affinity calculations;
        data &lib..co_occurance;
        	set &lib..co_occurance;
            ANALYSIS_UNIT_FREQ = &curr_analysis_unit_freq;
            TOT_BASKET_DIMENSIONS = &tot_basket_dimensions;
        run;
        %*Affinity calculations;
        proc sql;
            create table &lib..affinity_calc as
            select
            b.ASSOC_ANALYSIS_UNIT,
            b.FREQ_CO_OCCUR,
            b.TOT_BASKET_DIMENSIONS,
            b.ANALYSIS_UNIT_FREQ,
            a.ANALYSIS_UNIT_FREQ as ASSOC_ANALYSIS_UNIT_FREQ,
            (b.FREQ_CO_OCCUR/b.ANALYSIS_UNIT_FREQ) as CONFIDENCE,
            (b.FREQ_CO_OCCUR/b.TOT_BASKET_DIMENSIONS) as SUPPORT,
            ((ASSOC_ANALYSIS_UNIT_FREQ)/b.TOT_BASKET_DIMENSIONS) as EXPECTED_CONFIDENCE,
            ((calculated CONFIDENCE)/(calculated EXPECTED_CONFIDENCE)) as LIFT
            from &lib..analysis_unit a, &lib..co_occurance b
            where a.&analysis_unit = b.ASSOC_ANALYSIS_UNIT;
        quit;
		%*Descriptive variable added to output dataset;
        data &lib..affinity_calc;
            set &lib..affinity_calc;
        	ANALYSIS_UNIT = /*"*/&curr_analysis_unit/*"*/;
        run;
		%*Reorder variables and gather results;
        proc sql;
        	create table &lib..affinity_calc as
            select
            ANALYSIS_UNIT, ANALYSIS_UNIT_FREQ, ASSOC_ANALYSIS_UNIT,
			ASSOC_ANALYSIS_UNIT_FREQ,
            FREQ_CO_OCCUR, TOT_BASKET_DIMENSIONS,
            SUPPORT, CONFIDENCE, EXPECTED_CONFIDENCE, LIFT
            from &lib..affinity_calc
            order by LIFT desc;
        quit;
		%if &analysis_unit_nb = 1 %then %do;
			%if %sysfunc(exist(&lib..mba_results)) %then %do;
				proc delete data = &lib..mba_results;
  				run;
			%end;
        	data &lib..mba_results;
            	set &lib..affinity_calc;
          	run;
        %end;
        %else %do;
        	data &lib..mba_results;
          		set &lib..mba_results &lib..affinity_calc;
        	run;
        %end;
	%end;
	proc delete data = &lib..analysis_unit &lib..basket_dimension &lib..&set._reduced
			&lib..basket_donors &lib..co_occurance &lib..affinity_calc;
	run;
%mend marketbasket;
%marketbasket

proc print data=&lib..mba_results;
	title "Market Basket Affinity Results";
run;
