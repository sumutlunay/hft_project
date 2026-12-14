/* Mock of the merged table hft_predata3 built in 00_Merge.sas */
data hft_predata3;
	input ticker $ fpedats :date9. anndats :date9. anntims lfr_analyst analysts;
	format fpedats anndats date9.;
	datalines;
AAA 31DEC2015 05JAN2016 30000 0.8 7
AAA 31DEC2015 06JAN2016 31000 1.4 7
AAA 31DEC2015 07JAN2016 32000 0.3 7
BBB 31DEC2015 10JAN2016 30000 2.1 12
BBB 31DEC2015 11JAN2016 31000 0.9 12
BBB 31DEC2015 12JAN2016 32000 1.2 12
BBB 31DEC2015 13JAN2016 33000 1.7 12
CCC 31DEC2015 15JAN2016 30000 0.5 3
CCC 31DEC2015 16JAN2016 31000 0.6 3
DDD 31DEC2015 20JAN2016 30000 1.1 41
DDD 31DEC2015 21JAN2016 31000 0.2 41
DDD 31DEC2015 22JAN2016 32000 0.7 41
;
run;

/* Calculate the lead analysts dummy (00_Merge.sas, unchanged) */
proc sort data= hft_predata3;
	by ticker fpedats descending lfr_analyst anndats anntims;
run;

data hft_predata3;
	set hft_predata3;
	leadstat + 1;
	by ticker fpedats descending lfr_analyst;
	if first.fpedats then leadstat=1;
run;

data hft_predata3;
	set hft_predata3;
	if analysts < 5 then lead_analyst = .; 
		else if 5<= analysts <10 and leadstat=1 then lead_analyst = 1;
		else if 10<= analysts <15 and leadstat<=2 then lead_analyst = 1;
		else if 15<= analysts <20 and leadstat<=3 then lead_analyst = 1;
		else if 20<= analysts <25 and leadstat<=4 then lead_analyst = 1;
		else if 25<= analysts <30 and leadstat<=5 then lead_analyst = 1;
		else if 30<= analysts <35 and leadstat<=6 then lead_analyst = 1;
		else if 35<= analysts <40 and leadstat<=7 then lead_analyst = 1;
		else if analysts>=40 and leadstat<=8 then lead_analyst = 1;
	else lead_analyst=0;
run;

proc print data=hft_predata3; run;
