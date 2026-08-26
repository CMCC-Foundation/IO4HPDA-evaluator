from dask_extensions.dask_framework import ESiWACEFramework

framework = ESiWACEFramework(name='ESiWACE3', tasks=[])

configs = './configs.toml'

if __name__ == '__main__':
    framework.setup_from_configuration(configs)
    framework.run_task(iterations = 1)
