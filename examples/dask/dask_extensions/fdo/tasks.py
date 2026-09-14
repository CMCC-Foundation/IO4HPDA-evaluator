from IO4HPDA import IO4HPDATask


class TropicalTaskFDO(IO4HPDATask):
    """Tropical nights on CMIP6 daily minimum temperature (tasmin).

    Unlike TropicalTask there is no coarsen(time=24): CMIP6 'day'/tasmin is already
    the daily minimum, so the count is a direct threshold on the native time axis.
    """

    def __init__(self, name, dataloader, **kwargs):
        super().__init__(name, dataloader)
        self.variable = kwargs.get('variable', 'tasmin')
        self.threshold = float(kwargs.get('threshold', 20.0))  # degC
        self.freq = kwargs.get('freq', '1YE')

    def run(self):
        ds = self.dataloader.data
        if self.variable not in ds.data_vars:
            raise KeyError(
                f"Variable '{self.variable}' is not in the dataset "
                f"(found: {sorted(ds.data_vars)}); check the variable facet of the query."
            )
        tasmin = ds[self.variable]
        units = str(tasmin.attrs.get('units', 'K'))
        # Converting the threshold instead of the array saves a full-size lazy operation.
        threshold = self.threshold + 273.15 if units in ('K', 'kelvin') else self.threshold
        tn_year = (tasmin >= threshold).resample(time=self.freq).sum()
        result = tn_year.compute()
        print(f"[i] tropical nights: {int(result.sum())} "
              f"(units='{units}', threshold={threshold})")
