# -*- coding: utf-8 -*-
"""
Created on Wed Mar  2 08:28:48 2022

@author: Joel.Atwood
"""
from SNOW_data_class_9_b5 import SnowData_retrieve
import pandas as pd
from pandas.plotting import table
import numpy as np
import matplotlib.pyplot as plt
import urllib.request, json
from datetime import datetime, timedelta
import os, shutil


def create_tables():
    #%% get sites
    with urllib.request.urlopen("https://nwcc-apps.sc.egov.usda.gov/awdb/basin-defs/site-lists/co_8_WTEQ.json") as url:
        WTEQSites = json.loads(url.read().decode())

    with urllib.request.urlopen("https://nwcc-apps.sc.egov.usda.gov/awdb/basin-defs/site-lists/co_8_RES.json") as url:
        RESSites = json.loads(url.read().decode())

    with urllib.request.urlopen("https://nwcc-apps.sc.egov.usda.gov/awdb/basin-defs/site-lists/co2_8_WTEQ.json") as url:
        SUB_WTEQSites = json.loads(url.read().decode())

    SNOW_Sites = []
    for i in WTEQSites:
        SNOW_Sites += i["station_list"]

    RES_Sites = []
    for i in RESSites:
        RES_Sites += i["station_list"]
    RES_Sites = list(set(RES_Sites))


    #%% get Snow data
    start = str(datetime.now())[:7] + '-01'
    start = str(datetime.now() - timedelta(days=28))[:7] + "-01"
    obj = SnowData_retrieve(stationTriplets= SNOW_Sites,
                      start_date = start,
                      end_date = "current",
                      sample_interval = "SEMIMONTHLY",
                      networks = ["SNTL","SNOW"],
                      get_elements = ["WTEQ"],
                      ordinals = [1],
                      warnings_off= True)
    SNWdata = obj.download()
    SNW_norms = obj.get_CentralTendency()
    start = str(datetime.now() - timedelta(days=366+28))[:7] + "-01"
    end = str(datetime.now() - timedelta(days=366))[:7] + "-01"
    # last year snow data
    obj = SnowData_retrieve(stationTriplets= SNOW_Sites,
                      start_date = start,
                      end_date = end,
                      sample_interval = "SEMIMONTHLY",
                      networks = ["SNTL","SNOW"],
                      get_elements = ["WTEQ"],
                      ordinals = [1],
                      warnings_off= True)
    LY_SNWdata = obj.download()

    #%% get reservoir data
    start = str(datetime.now() - timedelta(days=28))[:7] + "-01"
    obj = SnowData_retrieve(stationTriplets= RES_Sites,
                      start_date = start,
                      end_date = "current",
                      sample_interval = "MONTHLY",
                      networks = ["BOR"],
                      get_elements = ["RESC"],
                      ordinals = [1],
                      warnings_off= True)
    RESdata = obj.download()
    RES_norms = obj.get_CentralTendency()
    # get last year reservoir data
    start = str(datetime.now() - timedelta(days=366+28))[:7] + "-01"
    end = str(datetime.now() - timedelta(days=366))[:7] + "-01"
    obj = SnowData_retrieve(stationTriplets= RES_Sites,
                      start_date = start,
                      end_date = end,
                      sample_interval = "MONTHLY",
                      networks = ["BOR"],
                      get_elements = ["RESC"],
                      ordinals = [1],
                      warnings_off= True)
    LY_RESdata = obj.download()
    Stationdb = obj.stationdatabase

    #%%calculate all swe data
    Final_SWE_Data = {}

    for i in WTEQSites:
        df = pd.DataFrame(index = ["# of Sites","% Median","Last Year % Median"])
        for k in SUB_WTEQSites:
            idsub = [s for s in k["id"].split(",")]
            idmain = [s for s in i["id"].split(",")]
            val = []
            for g in idmain:
                for f in idsub:
                    lgth = len(g)
                    val.append(f[:lgth] in g)
            if any(val):
                swe = []
                swe_norm = []
                LY_swe = []
                LY_swe_norm = []
                for j in k["station_list"]:
                    try:
                        if not np.isnan(SNWdata[j].values[-1]) and not np.isnan(SNW_norms[j].loc[SNW_norms[j].index == str(datetime.now().month) + '-1'].values):
                            swe.append(SNWdata[j].values[-1][0])
                            swe_norm.append(SNW_norms[j].loc[SNW_norms[j].index == str(datetime.now().month) + '-1'].values[0][0])
                        if not np.isnan(LY_SNWdata[j].values[-1]) and not np.isnan(SNW_norms[j].loc[SNW_norms[j].index == str(datetime.now().month) + '-1'].values):
                            LY_swe.append(LY_SNWdata[j].values[-1][0])
                            LY_swe_norm.append(SNW_norms[j].loc[SNW_norms[j].index == str(datetime.now().month) + '-1'].values[0][0])
                    except:
                        print("no norm for " + j)
                        continue
                prcSWE = np.round((sum(swe)/sum(swe_norm))*100,decimals=1)
                prcSWELY = np.round((sum(LY_swe)/sum(LY_swe_norm))*100, decimals = 1)
                count =  np.round(len(swe), decimals = 0)
                df[k["name"]] = [count,prcSWE,prcSWELY]
        df = df.T
        df["# of Sites"] = df["# of Sites"].astype(int)
        Final_SWE_Data[i["name"]] = df

    #%% calculate all res data
    Final_RES_Data = {}
    for i in RESSites:
        df = pd.DataFrame(index = ["Current Storage (KAF)","LY Storage (KAF)","Median (KAF)","Percent of Median"])
        if datetime.now().month == 1:
            res_date_time = '12'+'-1'
        else:
            res_date_time = str(datetime.now().month - 1) + '-1'
        for k in i['station_list']:
            curval = np.round(RESdata[k].values[0][0]/1000,decimals=2)
            LY_val = np.round(LY_RESdata[k].values[0][0]/1000,decimals=2)
            try:
                med_val = np.round(RES_norms[k].loc[ RES_norms[k].index == res_date_time].values[0][0]/1000, decimals=2)
                pct_norm = np.round((curval/med_val) * 100, decimals=1)
                df[Stationdb.loc[Stationdb.index == k,'name'][0]] = [curval,LY_val,med_val,pct_norm]
            except:
                print(f'{Stationdb.loc[Stationdb.index == k,"name"][0]} doesnt have median')
        Final_RES_Data[i['name']] = df.T


    #%% make sub directory

    try:
        shutil.rmtree("../Tables_SWE")
        shutil.rmtree("../Tables_RES")
        os.mkdir("../Tables_SWE")
        os.mkdir("../Tables_RES")
    except:
        os.mkdir("../Tables_SWE")
        os.mkdir("../Tables_RES")

    #%% res tables
    plt.close('all')
    for i in Final_RES_Data.keys():
        try:
            height = Final_SWE_Data[i].shape[0]*0.45 + 1
            if height < 3: height = 3
            if i =="South Platte": height = 8
            f, ax = plt.subplots(figsize=(15,height))

            ax.xaxis.set_visible(False)  # hide the x axis
            ax.yaxis.set_visible(False)  # hide the y axis
            ax.set_frame_on(False)
            tble = table(ax, Final_RES_Data[i], loc='best')
            cellDict = tble.get_celld()
            if i !="South Platte":
                for k in cellDict.keys():
                    cellDict[k].set_height(.1)
            else:
                for k in cellDict.keys():
                    cellDict[k].set_height(.05)
            tble.auto_set_font_size(False)
            tble.set_fontsize(13)
            ax.set_title(i + " Reservoir Data")
            f.tight_layout()
            plt.savefig("../Tables_RES/"+ i + "_RES.png", format = "png")
        except:
            print("no data for " + i)
            continue
    plt.close("all")

    #%% SWE tables
    plt.close('all')
    for i in Final_SWE_Data.keys():
        try:
            height = Final_SWE_Data[i].shape[0]*0.45 + 1
            if height < 3: height = 3
            f, ax = plt.subplots(figsize=(15,height))

            ax.xaxis.set_visible(False)  # hide the x axis
            ax.yaxis.set_visible(False)  # hide the y axis
            ax.set_frame_on(False)
            tble = table(ax, Final_SWE_Data[i], loc='best')
            cellDict = tble.get_celld()
            for k in cellDict.keys():
                cellDict[k].set_height(.1)
            tble.auto_set_font_size(False)
            tble.set_fontsize(13)
            ax.set_title(i + " Sub-Basin Snow Data")
            f.tight_layout()
            plt.savefig("../Tables_SWE/"+ i+"_SWE.png", format = "png")
        except:
            print("no data for " + i)
            continue
    plt.close("all")

if __name__ == "__main__":
    create_tables()