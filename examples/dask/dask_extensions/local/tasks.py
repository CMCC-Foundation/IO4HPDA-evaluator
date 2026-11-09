import xarray as xr

from IO4HPDA import IO4HPDATask

class AnomalyTask(IO4HPDATask):
    def __init__(self, name, dataloader, **kwargs):
        super().__init__(name,dataloader)

    def run(self):
        ds = self.dataloader.data
        month_climatology = ds.sel(time=slice("1981-01", "1990-12")).T_2M.groupby("time.month").mean()
        target = ds.sel(time=slice('1991-01','2000-12'))
        target_monthly = target.T_2M.resample(time='1ME').mean()
        anomaly = target_monthly.groupby("time.month") - month_climatology
        anomaly.compute()

class TropicalTask(IO4HPDATask):

    def __init__(self, name, dataloader, **kwargs):
        super().__init__(name,dataloader)

    def run(self):
        ds = self.dataloader.data
        t2m = ds["T_2M"]
        t2m_celsius = t2m - 273.15
        #tmin_daily = t2m_celsius.resample(time="1D").min()
        tmin_daily = t2m_celsius.coarsen(time=24).min()
        tropical_nights = tmin_daily >= 20.0
        tn_year = tropical_nights.resample(time="1YE").sum()
        tn_year.compute()

class TemporalResamplingTask(IO4HPDATask):

    def __init__(self, name, dataloader, **kwargs):
        super().__init__(name, dataloader)

    def run(self):
        ds = self.dataloader.data
        ds.resample(time='1YE').mean(dim='time').compute()


class SpatialResamplingTask(IO4HPDATask):

    def __init__(self, name, dataloader, **kwargs):
        super().__init__(name, dataloader)

    def run(self):
        ds = self.dataloader.data
        ds.mean(dim=['lat', 'lon']).compute()