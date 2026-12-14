/* Mock of ibes.det_epsus as read by 04_Ibes.sas */
libname ibes ".";
data ibes.det_epsus;
	input ticker $ analys fpedats :date9. anndats :date9. anndats_act :date9. measure $ fpi $;
	format fpedats anndats anndats_act date9.;
	datalines;
AAA 1 31MAR2015 02JAN2015 20APR2015 EPS 6
AAA 2 31MAR2015 15JAN2015 20APR2015 EPS 6
AAA 3 31MAR2015 03FEB2015 20APR2015 EPS 6
AAA 4 31MAR2015 20FEB2015 20APR2015 EPS 6
AAA 5 31MAR2015 10MAR2015 20APR2015 EPS 6
AAA 1 30JUN2015 05APR2015 20JUL2015 EPS 6
AAA 2 30JUN2015 22APR2015 20JUL2015 EPS 6
AAA 3 30JUN2015 12MAY2015 20JUL2015 EPS 6
AAA 4 30JUN2015 01JUN2015 20JUL2015 EPS 6
AAA 5 30JUN2015 20JUN2015 20JUL2015 EPS 6
;
run;

data ibes0;
set ibes.det_epsus;
if year(fpedats)>1989;
if measure = "EPS";
if fpi = 6; /* One quarter ahead */
day_interval = intck('day', anndats, anndats_act);
run;

proc sort data=ibes0; by day_interval; run;

/* Keep the first forecast for analyst-firm-fpedats triples */
proc sort data=ibes0 out=triples(keep=ticker fpedats analys anndats) nodupkey; 
	by ticker fpedats analys; 
run;

/* Keep the unique firm-forecast days for lead-lag identification */
proc sort data=triples out=uniques (keep=ticker anndats) nodupkey; 
	by ticker anndats; 
run;

/* Now, leads and lags for firm-forecast days */
proc expand data=uniques out=prepost (keep=ticker anndats pre1date pre2date post1date post2date);
	convert anndats = pre1date/transformout=(lag 1);
	convert anndats = pre2date/transformout=(lag 2);
	convert anndats = post1date/transformout=(lead 1);
	convert anndats = post2date/transformout=(lead 2);
	by ticker;
run;

/*Back to main data*/
proc sql;
	create table ibes1
	as select a.*, b.pre1date, b.pre2date, b.post1date, b.post2date
	from ibes0 as a
	left join prepost as b
	on a.ticker = b.ticker
	and a.anndats = b.anndats;
quit;

data ibes1;
	set ibes1;
	lfr_fcst = (intck('day', pre1date, anndats) + intck('day', pre2date, anndats))/(intck('day', anndats, post1date)+intck('day', anndats, post2date));
	lfr_fcst_num = intck('day', pre1date, anndats) + intck('day', pre2date, anndats);
	lfr_fcst_den = intck('day', anndats, post1date)+intck('day', anndats, post2date);
run;

proc sql;
	create table groups
	as select analys, ticker, fpedats, sum(lfr_fcst_num) as lfr_num, sum(lfr_fcst_den) as lfr_den, count(analys) as times
	from ibes1
	group by analys, ticker, fpedats
;
quit;

proc print data=groups; run;
