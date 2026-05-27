#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Created on Sat Dec 14 14:11:58 2019

@author: joel
version 0.4 Parallelized downloads, daily downloads experiemental 
version 0.5.1: download daily bug fixed. Now downloads all daily values correctly
version 0.5.1: old functions removed. added and fixed commenting
version 0.6.0: added multiple networks not just SNOTEL.
version 0.6.1: download monthy and semimontly
version 0.7.0: Added ability to save downloaded data to sqlite database and load databases
version 0.8.0: Added ability to download central tendency values
version 0.8.1: Added begin date for each element as a dict to the database
version 0.8.2: Added ability to pull data flags if needed
version 0.8.3: fixed some bugs with datetime pulls
version 0.8.4: Added ability to fetch data for a user specified number of sites near to a user provided list of sites with "find_nearby_sites" function
version 0.9.b3_3: Added "getInstantaneousData" method for pulling all data including suspect data
version 0.9.b3_3_db: fixed flags in daily download functions
version 0.9.b4: Rewrote loading and saving to sqlite db. 30% improvement write time and 920% read time improvement. 
                Now will append new data based on time stamp and stationTriplet or update values in row with same time stamp and stationTriplet.
version 0.9.b5: add ability to to use different sample rates with getinstantaneous method. Fixed several bugs. 
"""
import os

from zeep import Client
from zeep.helpers import serialize_object
import numpy as np
import dask
from dask.diagnostics import ProgressBar
import pandas as pd
import sqlite3
from datetime import datetime
import time
import warnings
from typing import Sequence
from pathlib import Path

class SnowData_retrieve:
    """Main class for loading data from Snow Survey networks.
    
    Functions:
        -load_stationdatabase: Loads station metadata from 'SNOW_station.db' 
        -stationTriplets: Creates a list of required sites to process via site IDs'
        -db_fetch: load data saved in database into pandas arrays for each site stored in a dictionary
        -updatestationDataBase: used to create stationdatabase as 'SNOW_station.db'    
        -save_to_db: Can save fetched data to new table in sqllite data.db database specified by user
        -load_from_db: Load data previously saved in data.db database.
        -stringsplit: converts strings pulled from database back into lists
        -siteselect: function for compiling all sites and elements needed for download
        -download: metafuction for downloading data
        -data_fetch_h: function used in 'download_hourly' to parrallelise data retreval
        -download_hourly: function to download hourly data
        -dwnl_index: Function used in 'data_fetch_nh' and 'download_nh' creates the index with a given frequency for downloading non-hourly data
        -data_fetch_nh: function used in download non-hourly intervals to parrallelise data retreval
        -download_nh: function to download non-hourly data
        -data_fetch_ct: Parralelized data fetch for 'get_CentralTendency' function
        -get_CentralTendency: Fetches the central tendency of elements. Only avaiable for some elements at select intervals.
        -get_element_def: produces a dataframe of all possible elementCDs, element names and units.
        -find_nearby_sites: Will find nearby sites and add them to site list.
        -haversine: calculates distance between geographic coordinates taking into account the curvature of the earth

        """
    def __init__(self, sitenames=[], start_date=None, end_date=None, sample_interval='DAILY',
                 stationTriplets=[], networks=['SNTL'], get_elements=[], ordinals=[],
                 flags=False, warnings_off=False):
        '''
        Initiats the creation of the SnowData_retrieve objecty.      

        Parameters
        ----------
        sitenames : LIST, optional
            list of sites names or states. examples: 
                >['CODCO'] downloads all sites in Colorado data colections office
                >[Med Bow','Signal Peak'] downloads data from Med Bow and signal peak SNOTEL sites
                >['CO','UT'] downloads all data from Colorado and Utah.
            The default is [].
        start_date : STRING, optional
            list containing a stingle string in the form 'YYYY-MM-DD HH:00:00' or 'YYYY-MM-DD'.
            The default is None.
        end_date : STRING, optional
            list containing a stingle string in the form 'YYYY-MM-DD HH:00:00' or 'YYYY-MM-DD' or 'current'
            The default is None.
        sample_interval : STRING, optional
            a string telling the download meta-function what interval to download.
            If none user will be prompted.
            The default is None.
        stationTriplets : LIST, optional
            Used to fetch sites based off of site ID. Note: you can use either 'stationTriplets' or 'sitenames'
            >[ '859:WY:SNTL','872:WY:SNTL'] 
            The default is [].
        networks : LIST, optional
            Define the data colection network. Helpful when using 'sitenames' where multiple networks have a site of the same name or states.
                >[SNOTEL, SCAN, SNOW] will download data from SnowTel, SCAN and Snow Course networks.
                >[] will download data from all networks
                >if using 'stationTriplets' no need to use 'Network' parameter
                >note: 'stationTriplets' and 'sitenames' can be combined.
            The default is ['SNTL'].
        get_elements : LIST, optional
            list of elements to fetch. 
                >['PREC', 'SNWD'] will download precipitation and snowdepth
                >[] will download all elements excluding dummy elements 'ZDUM'.
            The default is [].
        ordinal : LIST, optional
            list of ordinals 
            >[1,2] will download ordinal 1 and 2 (if avaiable) of elements in 'get_elements'
            >[] will download all avaiable ordinals for each element specified
            The default is [].
        flags : BOOLION, optional
            If flags==True. Quality Control flags will be saved to the dataframe.
            The default is False.
        warnings_off : TYPE, optional
            Warns when there is an issue at a given site while downlaoding data.
            The default is False.

        Returns
        -------
        None.

        '''
         
        if type(sitenames) == str:
            sitenames = [sitenames]
        if type(get_elements) == str:
            get_elements = [get_elements]
        if type(networks) == str:
            networks = [networks] 
        if type(stationTriplets) == str:
            stationTriplets = [stationTriplets]

        stationTriplets = [triplet for triplet in stationTriplets if triplet not in ["1325:CO:SNTL", "1324:CO:SNTL", "1326:CO:SNTL", "1344:CO:SNTL"]]

        self.sitenames = sitenames
        self.stationTriplets = stationTriplets
        self.networks = ['SNTL' if x in ['SNOTEL','Snotel','snotel'] else x for x in networks] #replaces SNOTEL with SNTL which is what the web services is looking for
        self.get_elements = get_elements
        if end_date and start_date is not None:
           if len(end_date)<12 and end_date.upper()!='CURRENT':
               end_date = end_date[:10] + ' 00:00:00'         
           elif end_date.upper()=='CURRENT':
               end_date = datetime.now().strftime("%Y-%m-%d %H:00:00")
           if len(start_date)<12 and start_date.upper()!='CURRENT':
               start_date = start_date[:10] + ' 00:00:00'
           elif start_date.upper()=='CURRENT':
               raise ValueError(f'{start_date} is not an  option for the start date.')
        self.start = start_date
        self.end = end_date
        self.ordinal = ordinals
        self.data = []
        self.data_si = []
        self.flags = flags
        self.soil_elm = ['SMOV','SMOC','SMOX','SMON',
                         'SMS','SMV','SMX','SMN','STV',
                         'STX','STN','STO','RDC','SAL']
        self.url = "https://wcc.sc.egov.usda.gov/awdbWebService/services?WSDL"
        self.client = Client(wsdl=self.url)
        self.threads = 8
        try:
            self.stationdatabase = self.load_stationdatabase()
        except:
            print('If the data folder and stationdatabase.db file do not exist they will be created now.'+
                  ' Note: Data folder and station database contain all metadata for each station in AWDB.' +
                  ' Delete the data folder and stationdatabase.db file to refresh station list.')
            self.updatestationDataBase()
       
        self.smp_lst = ['DAILY','MONTHLY','SEMIMONTHLY','WATER_YEAR',
                       'CALENDAR_YEAR','HOURLY','SEASONAL','ANNUAL','ALL','FIRST_OF_DAY'] 
        if sample_interval.upper() not in self.smp_lst and sample_interval!=[]:
            raise ValueError(str(sample_interval)+' is not an availble sample intervals.'+
                             ' The available sample intervals are: '+str(self.smp_lst))
        self.sample_interval = sample_interval.upper()
        self.stationTriplets_list() #from names and other keys finds site IDs
        self.site_strt_end = {} #dictionaries of when the site can on
        #warnings:
        if  warnings_off:
            warnings.simplefilter(action='ignore', category=FutureWarning)
            warnings.simplefilter(action='ignore', category=UserWarning)


########### stationdatabase load and fetch functions ########################################## 
    
    def load_stationdatabase(self):
        '''

        Returns
        -------
        stdb : dataframe
            contains all station metadata in AWDB.

        '''
        con = sqlite3.connect('../data/stationdatabase.db')
        stdb = pd.read_sql('select * from stationdatabase', con)
        stdb = stdb.set_index('stationTriplet') 
        con.close()
        return stdb
    
    
    def db_fetch(self,i):
        '''
        Function to parallelize AWDB soap requests for downloading the station database.

        Parameters
        ----------
        i : string
            A station Triplet from the list of stations.

        Returns
        -------
        dct : dictionary
            Returns a dictionary of the desired parameters for the station database.

        '''
        time.sleep(.01)
        stel = self.client.service.getStationElements(stationTriplet=i)
        ordinal = []
        SMdepth = []
        Comp_ele = []
        sample_interval = []
        for j in stel:
            sample_interval.append(j['duration'])
            ordinal.append(j['ordinal'])
            if any(j['elementCd']==c for c in self.soil_elm) and j['heightDepth']: #find depth values of SM stack
                SMdepth.append(float(j['heightDepth']['value']))
                el = str(j['elementCd'])+'_'+str(j['ordinal'])+'_'+str(j['heightDepth']['value'])
                Comp_ele.append(el)
            else:
                el = str(j['elementCd'])+'_'+str(j['ordinal'])
                Comp_ele.append(el)
        dct = {'stationTriplet':i,'sample_interval':sample_interval,
             'SM Depth':SMdepth,'Comp_ele':Comp_ele,'ordinals':ordinal}
        return dct
    
    def updatestationDataBase(self):
        '''
        updates station data base for snotel and other networks. 
        This module saves it to file as a sqlite database

        Returns
        -------
        None.

        '''
        #initialize database
        folder_path = Path("../data")
        folder_path.mkdir(parents=True, exist_ok=True)
        con = sqlite3.connect('../data/stationdatabase.db')
        stations = self.client.service.getStations(logicalAnd=True)
        out = self.client.service.getStationMetadataMultiple(stationTriplets=stations)
        meta = pd.DataFrame(serialize_object(out))
        meta = meta.set_index('stationTriplet')
        meta.rename(columns = dict(zip(meta[['hud','huc']].columns, ['HUC8','HUC12'])),inplace = True) #rename columns
        col = ['name','site number','state','network','sample_interval','SM Depth',
             'Comp_ele','ordinals','countyName','beginDate',
             'endDate','HUC6','HUC8','HUC12','latitude','longitude',
             'elevation','stationDataTimeZone','stationTimeZone','fipsCountryCd',
             'fipsCountyCd','fipsStateNumber','shefId','actonId']
        database = pd.DataFrame(columns=col)
        database[meta.columns] = meta
        database['site number'] = [i.split(':')[0] for i in database.index]
        database['state'] = [i.split(':')[1] for i in database.index]
        database['network'] = [i.split(':')[2] for i in database.index]
        #database=database.
        huc6 = [None if (None==np.array([i,j])).all() 
         else np.array([i,j])[np.array([i,j])!= np.array(None)][0][:6]
         for i,j in zip(database['HUC12'],database['HUC8'])]
        database['HUC6'] = huc6
        lst = []
        for i in stations:
            dum = dask.delayed(self.db_fetch)(i)
            lst.append(dum)     
        with ProgressBar(): dctres = dask.compute(lst,num_workers=self.threads)[0]
        test = pd.DataFrame(dctres)
        test = test.set_index('stationTriplet')
        test = test.reindex(database.index)
        database.loc[test.index,test.columns]=test.map(str)
        database = database.map(str)  
        database.to_sql(name = 'stationdatabase',con=con)
        con.commit()
        #read from database to create station database dataframe
        ddum = pd.read_sql('select * from stationdatabase', con)
        self.stationdatabase = ddum.set_index('stationTriplet')
        con.close()

# saving and loading data into pandas dataframes ##########################################

    def save_to_db(self,data,Table_name,replace=False):
        '''
        Function for saving dictionaries created by the donwloads function

        Parameters
        ----------
        data : Dictionry of pandas dataframes
            DESCRIPTION.
        Table_name : string, optional
            DESCRIPTION. The default is None.
        stype : string, optional values can be 'append','replace'

        Raises
        ------
        TypeError
            If data is not a dictionary.
        ValueError
            columns in imbeded data frame can't contai 'name'

        Returns
        -------
        None.

        '''
        dbnames = self.stationdatabase['name']
        con = sqlite3.connect('Data.db')
        cursor = con.cursor()
        cursor.execute("select name from sqlite_master where type = 'table'")
        tables = [i[0] for i in cursor.fetchall()]
        keys = list(data.keys())
        keys = [i for i in keys if ':' in i]
        data = {i:j.dropna(axis=1, how='all') for i, j in zip(keys,data.values())}
        col = [data[i].columns.tolist() for i in keys]
        col = list(set([j for i in col for j in i]))
        numt = ['REAL' if len(i.split(':'))!=2 else 'TEXT' for i in col]
        colf = ['date','stationTriplet','name']+col    
        numt = ['TEXT','TEXT','TEXT']+numt        
        if replace == True or Table_name not in tables:
            cursor.execute('DROP TABLE IF EXISTS {}'.format(Table_name))
            sql_init = 'CREATE TABLE IF NOT EXISTS {}('.format(Table_name)
            sql = str(['\"'+i+'\"'+' '+j for i,j in zip(colf,numt)]).replace('[','').replace(']','').replace('\'','')
            cursor.execute(sql_init+sql+')')
            try:
                cursor.execute('''CREATE UNIQUE INDEX date_stationTripet ON {} ('date', 'stationTriplet')'''.format(Table_name))
            except Exception:
                pass
            print('Creating new table named \"{}\" and saving data to that table in data.db...'.format(Table_name))
        else:
            print('Appending or updating entries in table named \"{}\" in data.db...'.format(Table_name))
        for i in keys:
            dout = data[i].copy()
            dout.insert(0,colf[2],dbnames[i])
            dout.insert(0,colf[1],i)
            dout.index.name = 'date'
            dout.index = dout.index.astype('string')
            test = dout.to_records()
            names = test.dtype.names
            sql_init = 'INSERT OR REPLACE INTO {} {} VALUES '.format(Table_name,str(names))
            sql = str(tuple(['?' for i in names])).replace('\'','')
            cursor.executemany(sql_init+sql,list(test))
        con.commit()
        
        print('Done!')
        con.close() 


    def load_from_db(self):
        '''
        Reading tables from data base. Returns a list of dictionaries 
        like those returned from downloading.

        Returns
        -------
        out : TYPE
            DESCRIPTION.

        '''
        sdb = self.stationdatabase
        dbnames = {i:sdb.loc[i,'name']+'_'+sdb.loc[i,'network'] for i in sdb.index}
        con = sqlite3.connect('Data.db')
        cursor = con.cursor()
        cursor.execute("select name from sqlite_master where type = 'table'")
        tables = [i[0] for i in cursor.fetchall()]
        out = {}
        print('loading each table as a dictionary of pandas arrays of data for each site.')
        for i in tables:
            colf = cursor.execute('PRAGMA table_info({})'.format(i)).fetchall()
            colf = [i[1] for i in colf]
            cof = colf[3:]
            numt = ['<U16','<U16','<U16']+['float' if len(i.split(':'))!=2 else '<U16' for i in cof]
            stationTriplet = np.unique(np.array(con.execute("SELECT stationTriplet FROM {}".format(i)).fetchall()))
            dum = {}
            qr = 'SELECT * FROM {}'.format(i)
            nump = np.array(cursor.execute(qr).fetchall(),dtype=list(zip(colf,numt)))
            for j in stationTriplet:
                dumn = nump[nump['stationTriplet']==j]
                db = pd.DataFrame(dumn[cof],index=dumn['date'].astype('datetime64'))
                dum[dbnames[j]] = db
                dum[j] = db
            out[i] = dum
        con.close() 
        print('Done! Created ' + str(len(tables))+' dictionaries and will output them in a dictionary. Use dict.keys() for each datafetch')
        return out





### function that locates sites based on several different groups and keys ###############################################
    
    def stationTriplets_list(self):
        '''
        Creates a list of required sites to process via site IDs'

        Raises
        ------
        NameError
            DESCRIPTION.

        Returns
        -------
        None.

        '''

        #list of sites in Wyoming that are appart of CO DC). Use with snotel network and Snow courses
        wyco=['Battle Mountain','Blackhall Mtn','Brooklyn Lake','Casper Mtn.','Cinnabar Park', 'Crow Creek','Divide Peak',
              'Laprele Creek','Little Snake River','Med Bow','North French Creek','Old Battle','Reno Hill','Sage Creek Basin',
              'Sand Lake','South Brush Creek', 'Webber Springs','Whiskey Park', 'Windy Peak','Purgatory Gulch','Haskins Creek',
              'Fox Park #2', 'Foxpark','Albany','Libby Lodge','Hairpin Turn','Deep Lake','Moss Lake','Moss Lake #2','Moss Lake #2','Ryan Park',
              'Ryan Park','Laramie R and Pioneer Cnl nr Woods Lndg','Little Laramie R nr Filmore','Encampment R nr Encampment','Little Snake R nr Dixon',
              'North Platte R bl Guernsey Reservoir','North Platte R bl Glendo Reservoir','La Prele Ck nr Douglas','Pioneer Canal nr Woods',
              'Encampment R abv Hog Park Ck','Pass Ck nr Elk Mountain','North Platte R nr Sinclair','Medicine Bow R nr Hanna','Sweetwater R nr Alcova',
              'Laramie R nr Ft Laramie','Pole Mountain','North Barrett Creek','Deep Creek','Sandstone R.S.','Rock Creek',
              'North French Creek','South Brush Creek','Labonte','Boxelder #2','Boxelder #3','Buck Creek','Casper Mountain']

        ### find all sitenames and stationTriplets #####
        if all(elem in list(np.unique(np.array(self.stationdatabase.network))) for elem in self.networks)==False: 
            raise NameError("The network or networks of the object do not exist! please use these network names: " +str(list(np.unique(np.array(self.stationdatabase.network)))))                      
        stationTriplet = self.stationTriplets
        if self.networks == []:
            for i in self.sitenames:
                if i.upper() in ['CO','NM','WY','NV','CA','WA','OR','UT','AK','AZ']:
                    x = [m for m, n in zip(self.stationdatabase.index,
                                                        self.stationdatabase['state']) if n==i]        
                    stationTriplet = stationTriplet + x
                    
                elif i.upper() in ['CODCO']:
                    x = [m for m, n in zip(self.stationdatabase.index,
                                                        self.stationdatabase['state']) if n in ['CO','AZ','NM']]
                    y = [m for m, n in zip(self.stationdatabase.index,
                                        self.stationdatabase['name']) if n in wyco]
                    stationTriplet = stationTriplet + x + y
                elif i.upper() in ['WYCODCO']:
                    y = [m for m, n in zip(self.stationdatabase.index,
                                        self.stationdatabase['name']) if n in wyco]
                    stationTriplet=stationTriplet+y
                else:
                    x = [m for m, n in zip(self.stationdatabase.index,
                                         self.stationdatabase['name']) if n.lower()==i.lower()]
                    stationTriplet = stationTriplet+x
        else:
            for s in self.networks:
                for i in self.sitenames:
                    if i.upper() in ['CO','NM','WY','NV','CA','WA','OR','UT','AK','AZ']:
                        x = [m for m, n, p in zip(self.stationdatabase.index,
                                                            self.stationdatabase['state'],
                                                            self.stationdatabase['network']) if n==i and p.lower()==s.lower()]
                        stationTriplet = stationTriplet+x
                    elif i.upper() in ['CODCO']:
                        x = [m for m, n, p in zip(self.stationdatabase.index,
                                                            self.stationdatabase['state'],
                                                            self.stationdatabase['network']) if n in ['CO','AZ','NM'] and p.lower()==s.lower()]
                        y = [m for m,n, p in zip(self.stationdatabase.index,
                                             self.stationdatabase['name'],
                                             self.stationdatabase['network']) if n in wyco and p.lower()==s.lower()]
                        stationTriplet = stationTriplet + x + y
                    elif i.upper() in ['WYCODCO']:
                        y = [m for m,n,p in zip(self.stationdatabase.index,        
                                             self.stationdatabase['name'],
                                             self.stationdatabase['network']) if n in wyco and p.lower()==s.lower()]
                        stationTriplet = stationTriplet + y
                    else:
                        x = [m for m,n, p in zip(self.stationdatabase.index,
                                             self.stationdatabase['name'],  
                                             self.stationdatabase['network']) if n.lower()==i.lower() and p.lower()==s.lower()]
                        stationTriplet = stationTriplet + x
        self.stationTriplets=stationTriplet
        self.sitenames=[self.stationdatabase.loc[i]['name'] for i in stationTriplet]


        

####### download meta functions and helper functions ##############################################
    
    def download(self,**kwargs):
        '''
        Meta-function for all download operations. A dictionary can be passed as 
        kwargs for sample_interval 'ALL' to change the default of:
        filt='ALL',unitSystem='ENGLISH' to other parameters.
        
        The downloads_all function downloads all data dispite the flag, including suspect data.
        All other functions omit suspect data. The downloads all function also is not
        resampled to perserve data gapes and boogas values that will also be fetched.

        Parameters
        ----------
        **kwargs : DICTIONARY
            kwargs is for passing extra parameters to the download_all function.
            those parameters incude:
                        filt : STRING, optional
                            DESCRIPTION. The default is 'ALL'.
                        unitSystem : STRING, optional
                            DESCRIPTION. The default is 'ENGLISH'.
                        force : STRING, optional
                            DESCRIPTION. The default is False.
                
        Returns
        -------
        out : DICT
            Returns a dictionary of Pandas DataFrames.

        '''
        if self.sample_interval=='HOURLY':
            out = self.download_hourly()
        elif self.sample_interval in ['ALL','FIRST_OF_DAY','MIDNIGHT_ONLY']:
            for i in self.stationTriplets:
                if i.split(':')[-1]!='SNTL':
                    warnings.warn('Station '+str([i for i in self.stationTriplets if i.split(':')[-1]!='SNTL'])
                                  +' not in SNOTEL network.'+
                                 ' \'Download_all\' which is activated using the \'ALL\' '+
                                 'sample_interval is only available for SNOTEL network.')
                    self.stationTriplets=[i for i in self.stationTriplets if i.split(':')[-1]=='SNTL']
            out = self.download_all(**kwargs)
        else:
            out = self.download_nh()     
        return out

 
    def dwnl_index(self,start,end):
        ''' Creates the index with a given frequency for downloading non-hourly data'''
        if self.sample_interval=='SEMIMONTHLY':
            idx = pd.date_range(start,end,freq=pd.offsets.SemiMonthBegin(day_of_month=16))
        elif self.sample_interval=='MONTHLY':
            idx=pd.date_range(start,end,freq='MS')
        elif self.sample_interval=='DAILY':
            idx = pd.date_range(start,end,freq='D')
        elif self.sample_interval=='WATER_YEAR':
            # retrieves end of WY value
            idx = pd.date_range(start,end,freq='A-SEP')
            idx = idx+pd.DateOffset(hours=23,minutes=59)
        elif self.sample_interval=='CALENDAR_YEAR':
            idx = pd.date_range(start,end,freq='AS')
        elif self.sample_interval=='ANNUAL':
            # retrieves end of WY value
            idx = pd.date_range(start,end,freq='AS-OCT')
            idx = idx+pd.DateOffset(hours=23,minutes=59)
        else:
            raise ValueError(str(self.sample_interval) + ' is not supported. Please use one of the following: Hourly, Daily, Semimonthly, Monthly, Calendar_year, Water_year, Annual.')                         
        return idx

    def stringsplit(self,string):
        '''
        Database automatically loads lists as stings. This converts them back
        to a list of strings

        Parameters
        ----------
        string : TYPE
            String from stationdatabase.

        Returns
        -------
        clist : TYPE
            Converted list from a string in the stationdatabase

        '''
        """"""
        a=string.split(",")
        clist = []
        for k in a:
            k = k.replace(" ", "")
            k = k.replace("[", "")
            k = k.replace("]", "")
            k = k.replace("\'", "")
            clist.append(k)
        return clist
           
    
    def siteselect(self):
        '''
        Filters elements based on sample interval and ordinals defined by user.
        Is not invoked when sample_interval is set as 'ALL'.

        Returns
        -------
        None.

        '''     
        # get sites IDs
        stationTriplet=self.stationTriplets
        user_els = self.get_elements
        user_ord = self.ordinal
        samp_int = self.sample_interval
        Comp_ele = {}
        remove = []
        for i in stationTriplet:
            # fetches list of elements and ordinals from database
            elements = self.stringsplit(self.stationdatabase.loc[i,'Comp_ele'])
            elements = [i for i in elements if i.split('_')[0]!='ZDUM']
            samp_rate = self.stringsplit(self.stationdatabase['sample_interval'].loc[i])
            
            elem_avail = [i for i,j in zip(elements,samp_rate) if j==samp_int]
            elem_avail = [i for i in elem_avail if user_ord==[] or int(i.split('_')[1]) in user_ord]
            elem_avail = [i for i in elem_avail if user_els==[] or i.split('_')[0] in user_els]
            if elem_avail == []:
                nme = self.stationdatabase.loc[i,'name']
                a = ['All'] if user_els==[] else user_els
                warnings.warn('No elements available for '+str(i)+', also called: '+nme+', with the combination of these ordinals: '+
                      str(user_ord)+', the requested elements: '+ str(a)
                      +', and this sample intervals: '+str(samp_int))
                remove.append(i)
                
            elif user_els != [] and len(elem_avail) < len(user_els):
                els = [i.split('_')[0] for i in elem_avail]
                print('Not all elements are availble with this sample interval'
                      +'and ordinal choice. These elements will not be downloaded: '
                      +str([i for i in user_els if i not in els]))
            Comp_ele[i] = elem_avail
        self.stationTriplets = [i for i in stationTriplet if i not in remove]
        self.Comp_ele=Comp_ele

####### Download Hourly data using 'getHourly' method  ##############################################################      
        
    def data_fetch_h(self,j,k,start,end):
        '''
        function for parallelizing houly downloads

        Parameters
        ----------
        j : TYPE
            DESCRIPTION.
        k : TYPE
            DESCRIPTION.
        start : TYPE
            DESCRIPTION.
        end : TYPE
            DESCRIPTION.

        Returns
        -------
        dum : TYPE
            DESCRIPTION.

        '''
        idx = pd.date_range(start,end,freq='H') #for reindexing to keep index consistant
        element = k.split('_')[0]
        ordinal = k.split('_')[1]
        kwargs = {'stationTriplets':j,'elementCd':element,'ordinal':ordinal,'beginDate':start,'endDate':end}
        cols = [k+':flags' for i in [self.flags] if i==True]+[k] #column names of final dataframe in function
        Error = False
        #fetch data
        dobj = self.client.service.getHourlyData
        try: #attempt to download hourly data
            if element in self.soil_elm: #if soil moistures are needed add 'heightDepth' kwarg
                kwargs['heightDepth'] = {'unitCd':'IN','value':k.split('_')[2]}
            out = dobj(**kwargs)
        except: 
            warnings.warn("WebFault: error while downloading "+str(element)+"-"+str(ordinal)
                  +" from " +str(j)+"also called: " +str(self.stationdatabase.loc[j]['name']))
            dum = pd.DataFrame(index=idx,columns=cols)
            Error = True
        if Error == False:
            try: #finds and parces data downloaded from server
                dum = pd.DataFrame(serialize_object(out[0].values)).set_index('dateTime')
                dum.columns = [k+':flags',k]
                dum[k] = dum[k].astype('float')
                dum.index = pd.to_datetime(dum.index)
                dum=dum[cols].reindex(idx)
                if dum.isna().all()[0]:
                    print(out)
                    raise   
            except:
                warnings.warn("Unable to parce values into data frame for "+str(k)+
                              " at site "+str(self.stationdatabase.loc[j]['name'])+"."
                              +"returning None pandas dataframe.")
                dum = pd.DataFrame(index=idx,columns=cols)
        return dum
      
    def download_hourly(self):
        '''
        fetches houlry data using the getHourly method and parces the data 
        into a dictionary of pandas dataframes. "get_sites" is the station id 
        (ex:709:CO:SNTL) and Comp_ele is the elements (ex:'PREC_1').

        Raises
        ------
        ValueError
            DESCRIPTION.

        Returns
        -------
        results : TYPE
            DESCRIPTION.

        '''

        self.siteselect()
        Comp_ele = self.Comp_ele
        ID = self.stationTriplets
        start = self.start
        end = self.end
        flags = self.flags
        results = {}
        dd = []
        for j in ID:
            for k in Comp_ele[j]:
                dum=dask.delayed(self.data_fetch_h)(j,k,start,end) # for parallel processing
                dd.append(dum)
        with ProgressBar(): dd=dask.compute(dd,num_workers=self.threads)[0]
        cc=0
        #parse dataframes into dictionaries
        for j in ID:
            site_name = self.stationdatabase.loc[j]['name']    
            data = pd.DataFrame(index=dd[cc].index)
            for k in Comp_ele[j]:       
                dum=dd[cc]
                data[k]=dum[k].values
                if flags == True:
                    data[k+':flags'] = dum[k+':flags'].values
                cc+=1
            results[site_name] = data            
            if data.values.shape[0] == 0:
                raise ValueError('no data downloaded')
            results[self.stationdatabase.loc[j,'name']+'_'+j.split(':')[2]] = data
            results[j] = data
        return results
    
##### download non-hourly data using 'getData' method ###########################################
    
    def data_fetch_nh(self,j,k,start,end):
        '''
        function for parallelizing non-hourly downloads'

        Parameters
        ----------
        j : String
            A station triplet from the StationTriplet list.
        k : String
            An element-ordinal. 'Example: PREC_1'
        start : String
            start date for data download.
        end : String
            end data for data download.

        Returns
        -------
        dum : Pandas DataFrame
            Returns a pandas dataframe of downloaded data.

        '''
        idx = self.dwnl_index(start,end)
        element = k.split('_')[0]
        ordinal = k.split('_')[1]
        dur = self.sample_interval
        kwargs = {'stationTriplets':j ,'elementCd':element ,'ordinal':ordinal ,
                  'duration':dur, 'getFlags':True, 'beginDate':start, 'endDate':end}
        cols = [k+':flags' for i in [self.flags] if i==True]+[k]
        #fetch data
        dobj = self.client.service.getData
        Error = False
        try:
            if element in self.soil_elm:
                kwargs['heightDepth'] = {'unitCd':'IN' ,'value':k.split('_')[2]}
            out = dobj(**kwargs)
            didx = self.dwnl_index(out[0].beginDate ,out[0].endDate) #for reindexing to keep index consistant
        except:
            Error = True
            warnings.warn("WebFault: error while downloading "+str(element)+"-"+str(ordinal)
                  +" from " +str(j)+", also called: " +str(self.stationdatabase.loc[j]['name'])
                  +'. If connected to interent, elements may not be availabile'
                  +' for this given range of dates. \n')
            dum = pd.DataFrame(index=idx, columns=cols).astype('float') 
        #create dataframe from zeep object
        if Error == False:
            try: 
                if self.flags==True:
                    dum = pd.DataFrame(zip(serialize_object(out[0].flags),serialize_object(out[0].values)),columns=cols)
                else:
                    dum = pd.DataFrame(serialize_object(out[0].values),columns=cols)
                dum[k] = dum[k].astype('float')
                #If statement-loop for fixing bug where getData does not pull down dates yet leaves blanks for all non leap years. 
                if self.sample_interval=='DAILY':
                    nidx = []
                    for i in range(len(didx)):
                        if str(didx[i])[5:10]!='02-28':
                            nidx.append(didx[i])
                        elif str(didx[i+1])[5:10]!='02-29':
                            nidx = nidx + [didx[i], None]
                        else:
                            nidx.append(didx[i])
                    dum.index = pd.to_datetime(nidx, infer_datetime_format=True)
                    dum = dum.loc[dum.index.isna()==False]
                    dum = dum.reindex(idx)
                else:
                    dum = dum.set_index(didx)
                    
                    dum = dum.reindex(idx)
                
            except:
                warnings.warn("Unable to parce values into data frame for "+str(k)+
                              " at site "+str(self.stationdatabase.loc[j]['name'])+"."
                              +"returning None pandas dataframe.")
                dum = pd.DataFrame(index=idx, columns=cols)
        return dum

        
    def download_nh(self):
        '''
        Function downloads non-hourly data using the getData method.

        Returns
        -------
        results : dictionary
            returns a dictionary of pandas data frames from all sites. 
            The dictionaries can be accessed by sitenames or station triplet

        '''
        self.siteselect()
        Comp_ele = self.Comp_ele
        ID = self.stationTriplets
        start = self.start[:11]+'00:00:00'
        end = self.end[:11]+'00:00:00'
        results = {}
        dd = []
        for j in ID:
            for k in Comp_ele[j]:
                dum = dask.delayed(self.data_fetch_nh)(j,k,start,end) # for parallel processing
                dd.append(dum)
        with ProgressBar(): dd = dask.compute(dd,num_workers=self.threads)[0]
        cc = 0
        for j in ID:
            add = len(Comp_ele[j])
            data = pd.concat(dd[cc:add+cc],axis=1)
            cc += add
            results[self.stationdatabase.loc[j,'name']+'_'+j.split(':')[2]]=data
            results[j] = data
        return results

#### download all data using getInstantaneousData method ###################################

    def data_fetch_all(self,j,k,start,end,filt,unitSystem):
        '''
        function for parallelizing getinstantainious method downloads

        Parameters
        ----------
        j : String
            A station triplet from the StationTriplet list.
        k : String
            An element-ordinal. 'Example: PREC_1'
        start : String
            start date for data download.
        end : String
            end data for data download.
        filt : TYPE
            DESCRIPTION.
        unitSystem : TYPE
            DESCRIPTION.

        Returns
        -------
        dum : TYPE
            DESCRIPTION.

        '''
        element = k.split('_')[0]
        ordinal = k.split('_')[1]
        kwargs = {'stationTriplets':j ,'elementCd':element ,'ordinal':ordinal,
                  'beginDate':start, 'endDate':end,'filter':filt,
                  'unitSystem':unitSystem}
        cols=[k+':flags' for i in [self.flags] if i==True]+[k]
        #fetch data
        dobj = self.client.service.getInstantaneousData
        Error=False
        try:
            if element in self.soil_elm:
                kwargs['heightDepth'] = {'unitCd':'IN' ,'value':k.split('_')[2]}
            out = dobj(**kwargs) #for reindexing to keep index consistant
        except:
            warnings.warn("WebFault: error while downloading "+str(element)+"-"+str(ordinal)
                  +" from " +str(j)+", also called: " +str(self.stationdatabase.loc[j]['name'])
                  +'. If connected to interent, elements may not be availabile'
                  +' for this given range of dates. \n')
            dum = pd.DataFrame(columns=cols) 
            Error = True
        #create dataframe from zeep object
        if Error == False:
            try: 
                dum = pd.DataFrame(serialize_object(out[0].values))
                dum.index = pd.to_datetime(dum['time'].values,infer_datetime_format=True)
                dum = dum.drop(columns=['time'])
                if self.flags == False: dum=dum.drop(columns=['flag'])
                dum.columns = cols
                dum[k] = dum[k].astype('float')           
            except:
                warnings.warn("Unable to parce values into data frame for "+str(k)+
                              " at site "+str(self.stationdatabase.loc[j]['name'])+"."
                              +"returning None pandas dataframe.")
                dum = pd.DataFrame(columns=cols)
        return dum

    def download_all(self, filt='ALL',unitSystem='ENGLISH',force=False):
        '''
        Downloads data using eh getinstantainious method. Additional arguments
        for this function are filter and unitSystem. Ths function will download all
        data incuding suspect values and bogus values (ie: timestamp 12:01:00).
        -filt: default='ALL'; additional options are: FIRST_OF_DAY, MIDNIGHT_ONLY"
        -unitSystem: default='ENGLISH'; additonal options are: LAST_COLLECTED 

        Parameters
        ----------
        filt : STRING, optional
            DESCRIPTION. The default is 'ALL'.
        unitSystem : STRING, optional
            DESCRIPTION. The default is 'ENGLISH'.
        force : STRING, optional
            DESCRIPTION. The default is False.

        Returns
        -------
        results : DICTIONARY
            Returns a dictionary of Pandas DataFrames for all sites downloaded.

        '''

        ID = self.stationTriplets
        if ID == []:
            print('No stations could be found: Check name and station network, or stationTriplet entered.')
        start = self.start
        end = self.end
        results = {}
        dd = []
        Comp_ele = {}
        if not force:
            for j in ID:
                ce = self.stringsplit(self.stationdatabase.loc[j,'Comp_ele'])
                ce = [i for i in ce if self.get_elements==[] or i.split('_')[0] in self.get_elements]
                ce = [i for i in ce if i.split('_')[0]!='ZDUM']
                ce = [i for i in ce if self.ordinal==[] or int(i.split('_')[1]) in self.ordinal]
                Comp_ele[j]=list(set(ce))
                for k in Comp_ele[j]:
                    dum = dask.delayed(self.data_fetch_all)(j,k,start,end,filt.upper(),unitSystem.upper()) # for parallel processing
                    dd.append(dum)
        else:
           for j in ID:
               ce=[]
               for p in self.get_elements:
                   ce=ce+[p+'_'+str(i) for i in self.ordinal]
               Comp_ele[j]=list(set(ce))
        with ProgressBar(): dd = dask.compute(dd,num_workers=self.threads)[0]
        cc = 0
        if len(dd)>0:
            for j in ID:
                add = len(Comp_ele[j])
                data=pd.concat(dd[cc:add+cc],axis=1)
                cc+=add
                results[self.stationdatabase.loc[j,'name']+'_'+j.split(':')[2]]=data
                results[j]=data
        else:
            print('No data was downloaded, check stations have avaible elements and ordinals')
        return results



#### get central Tendency ########################################################################
    def CTIndex (self,beginDay,beginMonth,endDay,endMonth,duration):
        '''
        

        Parameters
        ----------
        beginDay : str
            Variable extracted from soap response. Start day of the data returned.
        beginMonth : str
            Variable extracted from soap response. Start day of the data returned.
        endDay : str
            Variable extracted from soap response. Start day of the data returned.
        endMonth : str
            Variable extracted from soap response. Start day of the data returned.
        duration : str
            Variable extracted from soap response. Start day of the data returned.

        Returns
        -------
        index : list
            A list of the index approprate for a given duration.Monthly and Semi
            Monthly return a list of strings where the strings are the month and day. 
            Daily duration returns a list of julian days as ints. Hourly returns a list of 
            strings with the julian day and hour. Note as of 2/16/2022 no elements have
            hourly central tendency data.

        '''
        monthLength = {1:31, 2:29, 3:31, 4:30, 5:31, 6:30, 7:31, 8:31, 9:30, 10:31, 11:30, 12:31}    
        if duration == "DAILY":
            bjulianDay = 0
            for i in range(1,int(beginMonth)):
                bjulianDay += monthLength[i]
            bjulianDay += beginDay
            ejulianDay = 0
            for i in range(1,int(endMonth)):
                ejulianDay += monthLength[i]
            ejulianDay += endDay
            
            index = list(np.arange(bjulianDay,ejulianDay+1))
        
        elif duration == "HOURLY":
            bjulianDay = 0
            for i in range(1,int(beginMonth)):
                bjulianDay += monthLength[i]
            bjulianDay += beginDay
            ejulianDay = 0
            for i in range(1,int(endMonth)):
                ejulianDay += monthLength[i]
            ejulianDay += endDay
            index = []
            days = list(np.arange(bjulianDay,ejulianDay+1))
            hours = np.arange(0,24)
            for i in days:
                index += [str(i)+" "+ str(k)+":00" for k in hours]
        else:
            index = []
            for i in range(beginMonth,(endMonth+1)): 
                if duration == "SEMIMONTHLY":
                    index.append(str(i)+'-'+str(1))
                    index.append(str(i)+'-'+str(15))                   
                elif duration == "MONTHLY":
                    index.append(str(i)+'-'+str(1))
        return index
                    
        
        



        
            
    def data_fetch_ct(self,j,k,cttype,bmonth,emonth,bday,eday):
        '''
        function for parallelizing centeral tendency downloads'

        Parameters
        ----------
        j : String
            station triplet. Exampe: "1032:CO:SNTL"
        k : String
            Element to download. Example: "WTEQ".
        cttype : string
            centrel tendency type. median, mean, normal (default)
        bmonth : INT 
            Begin month to fetch. bmonth = 1. automatically pulls all ct for whole year
        emonth : INT
            End month to fetch. emonth = 12. automatically pulls all ct for whole year
        bday : INT
            Begin day to fetch. bday = 1. automatically pulls all ct for whole year
        eday : INT
            End day to fetch. eday = 31. automatically pulls all ct for whole year

        Returns
        -------
        df : dictionary of DataFrames for each site
            DESCRIPTION.

        '''

        kwargs = {'stationTriplets':j ,'duration':self.sample_interval ,'getFlags':True, 'elementCd':k,
                  'beginDay':bday,'beginMonth':bmonth,'endDay':eday,'endMonth':emonth,
                  'centralTendencyType':cttype}        
        dobj = self.client.service.getCentralTendencyData
        Error=False
        try:
            if k in self.soil_elm:
                kwargs['heightDepth']={'unitCd':'IN','value':k.split('_')[2]}
            out = dobj(**kwargs)
            ordDct = serialize_object(out[0])
            df = pd.DataFrame(ordDct['values'],columns=['values'])
            df['values'] = df['values'].astype(float)
            if df.empty:
                warnings.warn(f'no nomrals for {j} for {k}')
        except:
            Error = True
            warnings.warn("Error while downloading "+str(k)+" from " +str(j)+" also called: " 
                  +str(self.stationdatabase.loc[j]['name'])+'. Central tendency may not exist for '+str(self.sample_interval)+' or check internet connection.')
            return pd.DataFrame()
        if Error == False:
            try: 
                
                df.columns=[k+'_'+i for i in df.columns]
                idx = self.CTIndex(ordDct['beginDay'],ordDct['beginMonth'],ordDct['endDay'],ordDct['endMonth'],ordDct['duration'])
                df.index = idx
                return df
            except:
                warnings.warn("Unable to parce Central Tendency values into dataframe for "+str(k)+
                              " at site "+str(self.stationdatabase.loc[j]['name'])+"."
                              +"returning empty pandas dataframe.")
                return pd.DataFrame()
    
    
    
    def get_CentralTendency(self,centralTendencyType='Median'):
        '''
        Function to fetch the central tendency (CT) for an element.
        Can download the average,median,normal.

        Parameters
        ----------
        centralTendencyType : STRING, optional
            Will accept: average,median,normal as strings. The default is 'Normal'.

        Returns
        -------
        results : Dictionary
            Will return a dictionary of Pandas DataFrames

        '''       
        self.siteselect()
        cttype = centralTendencyType.upper()
        bmonth = 1
        emonth = 12
        bday = 1
        eday = 31
        Comp_ele = self.Comp_ele    
        ID = self.stationTriplets
        results = {}
        dd = []
        for j in ID:
            elem = list(set([i.split('_')[0] for i in Comp_ele[j]]))
            for k in elem:
                dum = dask.delayed(self.data_fetch_ct)(j,k,cttype,bmonth,emonth,bday,eday) # for parallel processing
                dd.append(dum)
        with ProgressBar(): dd = dask.compute(dd,num_workers=self.threads)[0]
        cc = 0
        if ID == []: 
            print('No elements availible to fetch central tendency data')
        else:
            for j in ID:
                elem = list(set([i.split('_')[0] for i in Comp_ele[j]]))
                add = len(elem)
                ndd = [i for i in dd[cc:add+cc] if i.shape[0]!=0]
                cc += add
                if ndd == []:
                    warnings.warn('No central tendency values for any of these elements: '
                                 +str(elem)+' for site '+str(j)+
                                 ', also called: '+str(self.stationdatabase.loc[j,'name'])+
                                 ' using '+str(cttype)+' with this duration: '+self.sample_interval
                                 + '. Will not return dataframe.')
                else:
                    data = pd.concat(ndd,axis=1)
                    #data = data.dropna('columns',how='all')
                    results[self.stationdatabase.loc[j,'name']+'_'+j.split(':')[2]] = data
                    results[j] = data                   
        if len(list(results.items())) > 0:            
            print('Central Tendency is output as a dictionary of Pandas arrays.')
        return results
    
##### fetches elements meta data from server ############################################   
    
                      
    def get_element_def(self):
        '''
        produces a dataframe off all possible elementCd and element names in Air and Water Database. 
        Good for refrencing different sensors and the sensor units

        Returns
        -------
        Pandas DataFrame
            Returns all of Snow Surveys elements, definitions and Units 

        '''
        out = self.client.service.getElements()
        return pd.DataFrame(serialize_object(out))
    
    
#### function to find nearby sites to sites listed in object ############################  
    
    def find_nearby_sites(self,amount_of_sites,dist=None,networks=[],nearbysites_dict=False):
        '''
        Finds the nearist sites to the list of sites given. 
        Can also filter by distance from origional site list.

        Parameters
        ----------
        amount_of_sites : INT
            How many nearby sites to fetch. 
        dist : INT, optional
            Maximume distance of sites to fetch. The default is None.
        networks : LIST of STRINGS, optional
            Defaults to networks listed in class instance. Add arguments here,
            the function will fetch other network stations near a given site.
        nearbysites_dict : Boolean, optional
            Will cause function to return a dictionary of pandas data frames of sites with distances in km.
            The default is False.

        Returns
        -------
        None by default
        Optional: nearbysites_dict=True
        Pandas Dataframe
            Dataframe contains list of nearby sites and the distance to those sites in km

        '''
        networks=[i if i!='SNOTEL' else 'SNTL' for i in networks]
        db = self.stationdatabase
        stationTriplet = self.stationTriplets
        #finds distance for all stations
        if len(networks) == 0:
            nearbysites = {}
            for i in stationTriplet:
                network_t = db.loc[db.index==i]['network'][0]
                lat = float(db.loc[(db.index==i)]['latitude'][0])
                long = float(db.loc[(db.index==i)]['longitude'][0])
                point2 = [lat, long]
                df = pd.DataFrame(index=db.loc[db.network==network_t].index)
                points1 = db[['latitude','longitude']].loc[db.network==network_t].copy().astype('float').to_numpy()
                df['dist(km)'] = self.haversine(points1, point2)
                df = df.drop(index=i)
                df = df.sort_values('dist(km)')
                if dist==None:
                    stationTriplet = stationTriplet + df.index[:amount_of_sites].tolist()
                    nearbysites[i] = df.iloc[:amount_of_sites].index.tolist()
                else:
                    stationTriplet = stationTriplet + df.iloc[:amount_of_sites,:].loc[df.dist<=dist].index.tolist()
                    nearbysites[i] = df.iloc[:amount_of_sites].loc[df.dist<=dist].index.tolist()
        else:
            nearbysites = {}
            for i in stationTriplet:
                lat = float(db.loc[(db.index==i)]['latitude'][0])
                long = float(db.loc[(db.index==i)]['longitude'][0])
                point2 = [lat, long]
                lst = [i for i, j in zip(db.index, db.network) if j in networks]
                df = pd.DataFrame(index=db.loc[lst].index)
                points1 = db[['latitude','longitude']].loc[lst].astype('float').to_numpy()
                df['dist(km)'] = self.haversine(points1, point2)
                try: 
                    df = df.drop(index=i)
                except:
                    pass
                df = df.sort_values('dist(km)')
                if dist==None:
                    stationTriplet = stationTriplet + df.index[:amount_of_sites].tolist()
                    nearbysites[i] = df.iloc[:amount_of_sites].index.tolist()
                else:
                    stationTriplet = stationTriplet + df.iloc[:amount_of_sites,:].loc[df['dist(km)']<=dist].index.tolist()
                    nearbysites[i] = df.iloc[:amount_of_sites].loc[df['dist(km)']<=dist].index.tolist()
        self.stationTriplets = list(set(stationTriplet)) #convert to a set to remove duplicates then back to a list
        if nearbysites_dict == True:
            return  nearbysites
            
        
    
    def haversine(self,points1,point2):
        '''
        An implementation of the that haversine distance formula for
        find distance between geographic points using latitude and longitude.
        Units are in km

        Parameters
        ----------
        points1 : numpy array
           2d array of latitude in column 0 and logitude in column 1 for all sites in the comparison.
        point2 : numpy array
            list of latitude in column 0 and logitude in column 1. 
            THis is the lat and long of the station being compared to the other stations.  

        Returns
        -------
        distance : numpy array
            1d numpy array of distances in km

        '''
        R = 6369 # approximent radius of the earth in km
        lat1 = np.radians(points1[:,0])
        lon1 = np.radians(points1[:,1])
        lat2 = np.radians(point2[0])
        lon2 = np.radians(point2[1])
        dlon = lon2 - lon1
        dlat = lat2 - lat1
        h = np.sin(dlat / 2)**2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon / 2)**2
        distance = R * 2*np.arcsin(np.sqrt(h))
        return distance    
######################### Downloads Resevoir Metadata ############################
   
    def getReservoirMetadata(self):
        cols = ['elevationAtCapacity','reservoirCapacity','stationTriplet','usableCapacity']
        rm = pd.DataFrame(index=cols, columns=self.siteID)
        out = self.client.service.getReservoirMetadataMultiple(self.siteID)
        for i, j in zip(out,self.stationTriplets):
            values = []
            for k in cols:
                try:
                    val = float(i[k])
                except:
                    val = i[k]
                values.append(val)
            rm[j] = values
        return rm

######################### Downloads streamflow forcast for streamflow poinst (stations=USGS) ############################
    
    def getForecast(self,FP: Sequence[tuple]):
        '''
        Download forcasted data based on publication date

        Parameters
        ----------
        FP : Truple
            DESCRIPTION.


        Returns
        -------
        distance : TYPE
            DESCRIPTION.

        '''
        stationTriplet=self.stationTriplets
        stationTriplet=[i for i in stationTriplet if i.split(':')[2]=='USGS']
        dd = []
        for i in stationTriplet:
            for k in FP:
                dum = dask.delayed(self.data_fetch_getf)(i,k[0],k[1]) # for parallel processing
                dd.append(dum)
        with ProgressBar(): dd=dask.compute(dd,num_workers=self.threads)[0]
        data = pd.concat(dd,axis=0)
        return data
            


    def data_fetch_getf(self,i,forecastPeriod,publicationDate):
            kwargs = {'stationTriplet':i,
                    'elementCd':'SRVO',
                    'forecastPeriod':forecastPeriod.upper(),
                    'publicationDate':publicationDate}
            try: 
                out = self.client.service.getForecast(**kwargs)
                data = pd.DataFrame(serialize_object(out))
            except:
                data = pd.DataFrame(columns=['calculationDate', 'elementCd', 'exceedenceProbabilities',
                                           'exceedenceValues', 'forecastPeriod', 'periodAverage',
                                           'publicationDate', 'stationTriplet', 'unitCd'])        
            return data        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
        
