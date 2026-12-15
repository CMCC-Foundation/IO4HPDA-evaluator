from IO4HPDA import IO4HPDAEnvironment
from dask.distributed import LocalCluster, Client, Nanny
from dask_jobqueue import LSFCluster

class DaskEnv(IO4HPDAEnvironment):
    def __init__(self, task, name, **kwargs):
        super().__init__(task, name)
        self.local = kwargs['local']
        self.nodes = kwargs['nodes']
        self.n_threads = 1
        self.cores = kwargs['cores']
        self.memory_limit = kwargs['memory_limit']
        self.dask_cluster = None
        self.local_directory = kwargs['local_directory']

    def get_dask_cluster(self):
        if self.local:
            return LocalCluster(
                n_workers=self.cores,
                memory_limit=self.memory_limit,
                threads_per_worker=1,
                local_directory=self.local_directory,
            )
        else:
            # Set queue, project, walltime and directories for your LSF system.
            return LSFCluster(
                queue='<LSF_QUEUE>',
                project='<LSF_PROJECT>',
                cores=self.cores,  # BSUB -n
                memory=self.memory_limit,  # BSUB -M (total memory per worker)
                use_stdin=True,
                n_workers=1,
                shared_temp_directory='<SHARED_TEMP_DIR>',
                log_directory='<LOG_DIR>',
                walltime='<HH:MM>',
                processes=self.cores,  # Dask number of process per Worker
                job_extra_directives=["-x"]  # BSUB extras flag
            )

    def setup(self, **config):
        if config != {}:
            self.cores = config['cores']
            self.nodes = config['nodes']
            self.memory_limit = config['memory_limit']
            self.local = config['local']
        self.dask_cluster = self.get_dask_cluster()
        _dask_client = Client(self.dask_cluster)
        _nanny = Nanny(_dask_client.cluster.scheduler.address)
        self.dask_cluster.scale(self.nodes * self.cores)
        _dask_client.wait_for_workers(self.nodes * self.cores)
        return True

    def teardown(self):
        # A task can expose write_output() to store its result: it is called here, after the
        # measured runs and before the cluster goes away, so the write is not timed.
        try:
            write_output = getattr(self.task, 'write_output', None)
            if callable(write_output):
                write_output()
        finally:
            self.dask_cluster.close()
