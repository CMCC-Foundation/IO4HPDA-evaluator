import os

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
        tmin_daily = t2m_celsius.coarsen(time=24).min()
        tropical_nights = tmin_daily >= 20.0
        tn_year = tropical_nights.resample(time="1YE").sum()
        tn_year.compute()

class TemporalResamplingTask(IO4HPDATask):
    """Yearly mean of the dataset.

    output_path = path  optional NetCDF file for the result. The result is kept by run() and written
                        by write_output(), which DaskEnv.teardown() calls after the measured runs
                        and before closing the cluster, so the write is not part of the timing.
    """

    def __init__(self, name, dataloader, **kwargs):
        super().__init__(name, dataloader)
        self.output_path = kwargs.get('output_path')
        self.result = None

    def run(self):
        ds = self.dataloader.data
        result = ds.resample(time='1YE').mean(dim='time').compute()
        if self.output_path:
            self.result = result

    def write_output(self):
        if not self.output_path or self.result is None:
            return
        output_dir = os.path.dirname(self.output_path)
        if output_dir:
            os.makedirs(output_dir, exist_ok=True)
        self.result.to_netcdf(self.output_path, mode='w')
        self.result = None
        print(f"[+] Temporal resampling written to '{self.output_path}'", flush=True)


class SpatialResamplingTask(IO4HPDATask):

    def __init__(self, name, dataloader, **kwargs):
        super().__init__(name, dataloader)

    def run(self):
        ds = self.dataloader.data
        ds.mean(dim=['lat', 'lon']).compute()