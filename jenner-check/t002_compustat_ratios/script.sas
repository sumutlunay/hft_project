/* Mock of the extract that 01_Compustat.sas reads from compd.funda */
data base0;
	input gvkey $ fyear datadate :date9. datafmt $ indfmt $ at ceq csho prcc_f dltt dlc lt ib sale;
	format datadate date9.;
	datalines;
001000 2012 31DEC2012 STD INDL 500 200 10 25.0 80 20 300 30 400
001000 2013 31DEC2013 STD INDL 560 230 10 28.5 90 25 330 36 450
001000 2014 31DEC2014 STD INDL 610 260 11 31.0 85 30 350 41 520
001000 2014 31DEC2014 RST INDL 610 260 11 31.0 85 30 350 41 520
002000 2013 31DEC2013 STD INDL 1200 700 40 12.0 150 60 500 90 900
002000 2014 31DEC2014 STD INDL 1300 760 41 13.5 160 70 540 99 980
003000 2014 31DEC2014 STD FS 900 100 5 8.0 10 5 800 12 150
;
run;

data base1;
	set base0;
	if datafmt = "STD";/*Non restated data*/
	if indfmt = "INDL"; /*Industrial format*/

	/*Standard Variables*/
/*Size*/
	size = log(csho*prcc_f);
	logat = log(at);

/*Leverage*/
	lev1 = (DLTT/AT);
	lev2 = (DLTT+DLC)/(prcc_f*csho);
	da = LT/AT;

/*ROA & ROE*/
	roa = ib/at;
	roe = ib/ceq;

/*Market to Book*/
	mtb = ((at - ceq) + (prcc_f*csho))/at;	

run;

/*Sales Growth*/
	/*Create Lag Sales*/
data lags;
	set base1 (rename=(
				sale = lagsale
				));
	lagyear=fyear+1;
	keep gvkey lagyear lagsale;
run;

proc sql;
	create table base2
	as select * 
	from base1 as a, lags as b
	where a.gvkey=b.gvkey
	and a.fyear = b.lagyear;
quit;

data base2;
	set base2;
	salgrowth = (lagsale-sale)/lagsale;
run;

proc print data=base2; var gvkey fyear size logat lev1 lev2 da roa roe mtb salgrowth; run;
