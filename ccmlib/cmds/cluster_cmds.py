import os
import subprocess
import sys

from ccmlib import common, repository
from ccmlib.cluster import Cluster
from ccmlib.cluster_factory import ClusterFactory
from ccmlib.cmds.command import Cmd, PlainHelpFormatter
from ccmlib.common import ArgumentError
from ccmlib.dse_cluster import DseCluster
from ccmlib.scylla_cluster import ScyllaCluster
from ccmlib.scylla_docker_cluster import ScyllaDockerCluster, ScyllaDockerNode
from ccmlib.scylla_loaders import (
    DEFAULT_LOADER_IMAGE, LB_POLICIES, DEFAULT_LB_POLICY,
    WORKLOAD_MODES, DEFAULT_WORKLOAD_MODE,
)
from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster
from ccmlib.scylla_monitoring import MonitoringStack
from ccmlib.scylla_node import ScyllaNode
from ccmlib.dse_node import DseNode
from ccmlib.node import Node, NodeError
from ccmlib.utils.ssl_utils import generate_ssl_stores_openssl

os.environ['SCYLLA_CCM_STANDALONE'] = '1'


def cluster_cmds():
    return [
        "create",
        "add",
        "populate",
        "list",
        "switch",
        "status",
        "remove",
        "clear",
        "liveset",
        "start",
        "stop",
        "flush",
        "compact",
        "stress",
        "updateconf",
        "updatedseconf",
        "updatelog4j",
        "setdir",
        "bulkload",
        "setlog",
        "scrub",
        "verify",
        "invalidatecache",
        "checklogerror",
        "showlastlog",
        "jconsole",
        "sctool",
        "monitoring",
        "loaders"
    ]


def parse_populate_count(v):
    if v is None:
        return None
    tmp = v.split(':')
    if len(tmp) == 1:
        return int(tmp[0])
    else:
        return [int(t) for t in tmp]


def _env_enables_monitoring():
    return os.environ.get('CCM_MONITORING', '').lower() not in ('', '0', 'false', 'no', 'off')


def _validate_monitoring_dir(parser, options):
    # Otherwise MonitoringStack silently falls back to the env var, default dir or a fresh clone.
    if options.monitoring_dir and not os.path.isdir(options.monitoring_dir):
        parser.error(f"--monitoring-dir {options.monitoring_dir} is not a directory")
    for opt in ('grafana_port', 'prometheus_port', 'alertmanager_port'):
        port = getattr(options, opt, None)
        if port is not None and not 0 < port < 65536:
            parser.error(f"--{opt.replace('_', '-')} must be between 1 and 65535")


def _apply_monitoring_ports(cluster, options, cluster_id):
    """Set monitoring ports: explicit option wins, else offset the defaults by cluster id."""
    defaults = MonitoringStack.default_ports(0)
    offsets = MonitoringStack.default_ports(cluster_id or 0)
    for key, base in defaults.items():
        explicit = getattr(options, key)
        if explicit is not None:
            setattr(cluster, key, explicit)
        elif getattr(cluster, key) == base:
            setattr(cluster, key, offsets[key])


class ClusterCreateCmd(Cmd):

    def description(self):
        return "Create a new cluster"

    def get_parser(self):
        usage = "usage: ccm create [options] cluster_name"
        parser = self._get_default_parser(usage, self.description(), formatter=PlainHelpFormatter())
        parser.add_option('--no-switch', action="store_true", dest="no_switch",
                          help="Don't switch to the newly created cluster", default=False)
        parser.add_option('-p', '--partitioner', type="string", dest="partitioner",
                          help="Set the cluster partitioner class")
        parser.add_option('-v', "--version", type="string", dest="version",
                          help="Download and use provided cassandra or dse version. If version is of the form 'git:<branch name>', then the specified cassandra branch will be downloaded from the git repo and compiled. (takes precedence over --install-dir)", default=None)
        parser.add_option('--docker-image', type="string", dest="docker_image",
                          help="The Docker/Podman image to deploy as Scylla nodes (e.g., scylladb/scylla:latest)")
        parser.add_option('--container-runtime', type="choice", dest="container_runtime",
                          help="Container runtime to use: 'docker' or 'podman' (default: auto-detect)",
                          choices=['docker', 'podman'], default=None)
        parser.add_option('-o', "--opsc", type="string", dest="opscenter",
                          help="Download and use provided opscenter version to install with DSE. Will have no effect on cassandra installs)", default=None)
        parser.add_option("--dse", action="store_true", dest="dse",
                          help="Use with -v to indicate that the version being loaded is DSE")
        parser.add_option("--dse-username", type="string", dest="dse_username",
                          help="The username to use to download DSE with", default=None)
        parser.add_option("--dse-password", type="string", dest="dse_password",
                          help="The password to use to download DSE with", default=None)
        parser.add_option("--install-dir", type="string", dest="install_dir",
                          help="Path to the cassandra or dse directory to use [default %default]", default="./")
        parser.add_option('-n', '--nodes', type="string", dest="nodes",
                          help="Populate the new cluster with that number of nodes (a single int or a colon-separate list of ints for multi-dc setups)")
        parser.add_option('-i', '--ipprefix', type="string", dest="ipprefix",
                          help="Ipprefix to use to create the ip of a node while populating")
        parser.add_option('-I', '--ip-format', type="string", dest="ipformat",
                          help="Format to use when creating the ip of a node (supports enumerating ipv6-type addresses like fe80::%d%lo0)")
        parser.add_option('-s', "--start", action="store_true", dest="start_nodes",
                          help="Start nodes added through -s", default=False)
        parser.add_option('-d', "--debug", action="store_true", dest="debug",
                          help="If -s is used, show the standard output when starting the nodes", default=False)
        parser.add_option('-b', "--binary-protocol", action="store_true", dest="binary_protocol",
                          help="Enable the binary protocol (starting from C* 1.2.5 the binary protocol is started by default and this option is a no-op)", default=False)
        parser.add_option('-D', "--debug-log", action="store_true", dest="debug_log",
                          help="With -n, sets debug logging on the new nodes", default=False)
        parser.add_option('-T', "--trace-log", action="store_true", dest="trace_log",
                          help="With -n, sets trace logging on the new nodes", default=False)
        parser.add_option("--vnodes", action="store_true", dest="vnodes",
                          help="Use vnodes (256 tokens). Must be paired with -n.", default=False)
        parser.add_option('--jvm_arg', action="append", dest="jvm_args",
                          help="Specify a JVM argument", default=[])
        parser.add_option('--profile', action="store_true", dest="profile",
                          help="Start the nodes with yourkit agent (only valid with -s)", default=False)
        parser.add_option('--profile-opts', type="string", action="store", dest="profile_options",
                          help="Yourkit options when profiling", default=None)
        parser.add_option('--ssl', type="string", dest="ssl_path",
                          help="Dir with client-encryption files. Scylla: ccm_node.pem, ccm_node.key (+ ccm_node.cer with --require_client_auth). "
                               "Cassandra/DSE: keystore.jks, cassandra.crt (+ truststore.jks for client auth)", default=None)
        parser.add_option('--require_client_auth', action="store_true", dest="require_client_auth",
                          help="Enable client authentication (only vaid with --ssl)", default=False)
        parser.add_option('--node-ssl', type="string", dest="node_ssl_path",
                          help="Dir with internode-encryption files. Scylla: trust.pem, ccm_node.pem, ccm_node.key. "
                               "Cassandra/DSE: keystore.jks, truststore.jks", default=None)
        parser.add_option('--gen-ssl', action="store_true", dest="gen_ssl",
                          help="Generate the Scylla PEM set (not Cassandra/DSE JKS) with openssl into the --ssl/--node-ssl dir if incomplete", default=False)
        parser.add_option('--gen-ssl-key-type', type="string", dest="gen_ssl_key_type",
                          help="Key type for --gen-ssl: 'rsa:<bits>' or an EC curve name (default: secp384r1)", default="secp384r1")
        parser.add_option("--scylla", action="store_true", dest="scylla",
                          help="Must specify --install-dir holding Scylla")
        parser.add_option("--scylla-manager", type="string", dest="scyllamanager",
                          help="Must specify root directory for scylla management")
        parser.add_option("--scylla-manager-package", type="string", dest="scylla_manager_package",
                          help="A remote path, where the scylla-manager RPMs are available")
        parser.add_option("--snitch", type="string", dest="snitch",
                          help="Supports 'org.apache.cassandra.locator.PropertyFileSnitch','org.apache.cassandra.locator.GossipingPropertyFileSnitch' used only in multidc clusters")
        parser.add_option("--id", type="int", dest="id",
                          help="Allows running multiple clusters in paralell (up to 100) each must have a unique id value 0-99, this will set the ipprefix value if one was not set to 127.0.<id>.")

        parser.add_option('--scylla-core-package-uri', type="string", dest="scylla_core_package_uri",
                          help="The path scylla relocatable package", default=None)

        parser.add_option('--scylla-tools-java-package-uri', type="string", dest="scylla_tools_java_package_uri",
                          help="The path scylla java tools relocatable package", default=None)

        parser.add_option('--scylla-jmx-package-uri', type="string", dest="scylla_jmx_package_uri",
                          help="The path scylla jmx relocatable package", default=None)

        parser.add_option('--scylla-unified-package-uri', type="string", dest="scylla_unified_package_uri",
                          help="The path scylla relocatable unified package", default=None)

        parser.add_option("--podman-image", type="string", dest="podman_image",
                          help="Create a podman-based Scylla cluster using this container image", default=None)
        parser.add_option("--inter-rack-delay", type="float", dest="inter_rack_delay",
                          help="Simulated one-way latency in ms between racks in the same DC (podman only)", default=1)
        parser.add_option("--inter-dc-delay", type="float", dest="inter_dc_delay",
                          help="Simulated one-way latency in ms between DCs (podman only)", default=50)
        parser.add_option("--packet-loss", type="float", dest="packet_loss",
                          help="Simulated packet loss percentage for cross-DC traffic (podman only)", default=0.0)
        parser.add_option("--pinning", action="store_true", dest="pinning",
                          help="Pin each podman node to dedicated CPU cores (podman only, requires enough host CPUs)", default=False)
        parser.add_option('--monitoring', action="store_true", dest="monitoring",
                          help="Enable automatic monitoring (scylla-monitoring stack) for this cluster", default=False)
        parser.add_option('--monitoring-dir', type="string", dest="monitoring_dir",
                          help="Path to scylla-monitoring checkout (default: SCYLLA_MONITORING_DIR env var)", default=None)
        parser.add_option('--grafana-port', type="int", dest="grafana_port",
                          help="Grafana port for monitoring [default: 3000, offset by --id]", default=None)
        parser.add_option('--prometheus-port', type="int", dest="prometheus_port",
                          help="Prometheus port for monitoring [default: 9090, offset by --id]", default=None)
        parser.add_option('--alertmanager-port', type="int", dest="alertmanager_port",
                          help="Alertmanager port for monitoring [default: 9093, offset by --id]", default=None)

        parser.epilog = """
        
        Examples of using relocatable packages:
        
        # create cluster from version uploaded to s3 (of the daily/nightly as example)
        ccm create scylla-reloc-1 -n 1 --scylla --version unstable/master:380
        
        # create cluster with own versions of each package
        ccm create scylla-reloc-1 -n 1 --scylla --version temp \\
            --scylla-core-package-uri=../scylla/build/release/scylla-package.tar.gz \\ 
            --scylla-tools-java-package-uri=../scylla-tools-java/temp.tar.gz \\
            --scylla-jmx-package-uri=../scylla-jmx/temp.tar.gz

        # create cluster with overwriting only one package
        ccm create scylla-reloc-1 -n 1 --scylla --version unstable/master:380 \\
            --scylla-core-package-uri=../scylla/build/dev/scylla-package.tar.gz

        Examples of using Docker/Podman:
        
        # create a 3-node cluster using Docker with latest Scylla
        ccm create scylla-docker-1 -n 3 --scylla --docker-image scylladb/scylla:latest
        
        # create a cluster using Podman
        ccm create scylla-podman-1 -n 3 --scylla --docker-image scylladb/scylla:5.4 --container-runtime podman
        
        # create and start a cluster in one command
        ccm create scylla-docker-2 -n 3 --scylla --docker-image scylladb/scylla-nightly:latest -s

        """


        return parser

    def validate(self, parser, options, args):
        # Docker/Podman-based clusters don't need install_dir
        if options.scylla and not options.install_dir and not options.docker_image and not options.podman_image:
            parser.error("must specify install_dir, --docker-image, or --podman-image when using scylla")
        if options.podman_image and options.dse:
            parser.error("--podman-image and --dse cannot be used together")
        if options.podman_image:
            options.scylla = True  # podman clusters are always Scylla
        if options.podman_image and options.docker_image:
            parser.error("--podman-image and --docker-image cannot be used together")
        Cmd.validate(self, parser, options, args, cluster_name=True)
        _validate_monitoring_dir(parser, options)
        if not (options.monitoring or _env_enables_monitoring()):
            for opt in ('monitoring_dir', 'grafana_port', 'prometheus_port', 'alertmanager_port'):
                if getattr(options, opt) is not None:
                    parser.error(f"--{opt.replace('_', '-')} requires --monitoring")
        if options.inter_rack_delay is not None and options.inter_rack_delay < 0:
            parser.error("--inter-rack-delay must be non-negative")
        if options.inter_dc_delay is not None and options.inter_dc_delay < 0:
            parser.error("--inter-dc-delay must be non-negative")
        if options.packet_loss is not None:
            if options.packet_loss < 0 or options.packet_loss > 100:
                parser.error("--packet-loss must be between 0 and 100")
        if options.ipprefix and options.ipformat:
            parser.print_help()
            parser.error(f"{parser.get_option('-i')} and {parser.get_option('-I')} may not be used together")
        self.nodes = parse_populate_count(options.nodes)
        if self.options.vnodes and self.nodes is None:
            print("Can't set --vnodes if not populating cluster in this command.")
            parser.print_help()
            sys.exit(1)
        if self.options.snitch and \
            (not isinstance(self.nodes, list) or
             not (self.options.snitch == 'org.apache.cassandra.locator.PropertyFileSnitch' or
                  self.options.snitch == 'org.apache.cassandra.locator.GossipingPropertyFileSnitch')):
            parser.print_help()
            sys.exit(1)

        if not options.version and not options.docker_image and not options.podman_image:
            try:
                common.validate_install_dir(options.install_dir)
            except ArgumentError:
                parser.print_help()
                parser.error(f"{options.install_dir} is not a valid cassandra directory. You must define a cassandra dir or version.")

            common.assert_jdk_valid_for_cassandra_version(common.get_version_from_build(options.install_dir))
        if common.is_win() and os.path.exists(r'c:\windows\system32\java.exe'):
            print(r"""WARN: c:\windows\system32\java.exe exists.
                This may cause registry issues, and jre7 to be used, despite jdk8 being installed.
                """)

        if options.scylla_core_package_uri:
            os.environ['SCYLLA_CORE_PACKAGE'] = options.scylla_core_package_uri
        if options.scylla_unified_package_uri:
            os.environ['SCYLLA_UNIFIED_PACKAGE'] = options.scylla_unified_package_uri
        if options.scylla_tools_java_package_uri:
            os.environ['SCYLLA_TOOLS_JAVA_PACKAGE'] = options.scylla_tools_java_package_uri
            # TODO: remove this export eventually, it's for backward
            # compatibility with the previous name
            os.environ['SCYLLA_JAVA_TOOLS_PACKAGE'] = options.scylla_tools_java_package_uri
        if options.scylla_jmx_package_uri:
            os.environ['SCYLLA_JMX_PACKAGE'] = options.scylla_jmx_package_uri

    def run(self):
        try:
            if self.options.scylla:
                if self.options.podman_image:
                    cluster = ScyllaPodmanCluster(
                        self.path, self.name,
                        podman_image=self.options.podman_image,
                        inter_rack_delay_ms=self.options.inter_rack_delay,
                        inter_dc_delay_ms=self.options.inter_dc_delay,
                        packet_loss_percent=self.options.packet_loss,
                        pinning=self.options.pinning,
                    )
                elif self.options.docker_image:
                    # Create Docker-based Scylla cluster
                    cluster = ScyllaDockerCluster(
                        self.path, 
                        self.name, 
                        docker_image=self.options.docker_image,
                        container_runtime=self.options.container_runtime
                    )
                else:
                    if self.options.scylla_manager_package:
                        from ccmlib.scylla_repository import setup_scylla_manager
                        manager_install_dir = setup_scylla_manager(self.options.scylla_manager_package)
                    else:
                        manager_install_dir = self.options.scyllamanager
                    cluster = ScyllaCluster(self.path, self.name, install_dir=self.options.install_dir,
                                            version=self.options.version, verbose=True, manager=manager_install_dir)
            elif self.options.dse or (not self.options.version and common.isDse(self.options.install_dir)):
                cluster = DseCluster(self.path, self.name, install_dir=self.options.install_dir, version=self.options.version, dse_username=self.options.dse_username, dse_password=self.options.dse_password, opscenter=self.options.opscenter, verbose=True)
            else:
                cluster = Cluster(self.path, self.name, install_dir=self.options.install_dir, version=self.options.version, verbose=True)
        except OSError as e:
            import traceback
            print(f'Cannot create cluster: {str(e)}\n{traceback.format_exc()}', file=sys.stderr)
            sys.exit(1)

        # CCM_MONITORING is only a creation-time default: once persisted, cluster.conf wins.
        if self.options.monitoring or _env_enables_monitoring():
            if not isinstance(cluster, ScyllaCluster):
                if self.options.monitoring:  # the env default is silently ignored for non-Scylla
                    print("Warning: --monitoring is only supported for Scylla clusters, ignoring.", file=sys.stderr)
            else:
                cluster.monitoring_enabled = True
                cluster.monitoring_dir = os.path.abspath(self.options.monitoring_dir) if self.options.monitoring_dir else None
                _apply_monitoring_ports(cluster, self.options, self.options.id)
                cluster._update_config()

        if self.options.partitioner:
            cluster.set_partitioner(self.options.partitioner)

        if self.options.snitch:
            cluster.set_snitch(self.options.snitch)

        if self.options.id:
            cluster.set_id(self.options.id)
            if not self.options.ipprefix:
                self.options.ipprefix = "127.0.%d." % self.options.id

        if cluster.cassandra_version() >= "1.2.5":
            self.options.binary_protocol = True
        if self.options.binary_protocol:
            cluster.set_configuration_options({'start_native_transport': True})

        if cluster.cassandra_version() >= "1.2" and self.options.vnodes:
            cluster.set_configuration_options({'num_tokens': 256})

        if not self.options.no_switch:
            common.switch_cluster(self.path, self.name)
            print(f'Current cluster is now: {self.name}')

        if not cluster.is_podman() and not (self.options.ipprefix or self.options.ipformat):
            self.options.ipformat = '127.0.0.%d'

        if self.options.gen_ssl:
            for d in filter(None, {self.options.ssl_path, self.options.node_ssl_path}):
                generate_ssl_stores_openssl(d, key_type=self.options.gen_ssl_key_type)

        if self.options.ssl_path:
            cluster.enable_ssl(self.options.ssl_path, self.options.require_client_auth)

        if self.options.node_ssl_path:
            cluster.enable_internode_ssl(self.options.node_ssl_path)

        if self.nodes is not None:
            try:
                if self.options.debug_log:
                    cluster.set_log_level("DEBUG")
                if self.options.trace_log:
                    cluster.set_log_level("TRACE")
                cluster.populate(self.nodes, self.options.debug, use_vnodes=self.options.vnodes, ipprefix=self.options.ipprefix, ipformat=self.options.ipformat)
                if self.options.start_nodes:
                    profile_options = None
                    if self.options.profile:
                        profile_options = {}
                        if self.options.profile_options:
                            profile_options['options'] = self.options.profile_options
                    if cluster.start(verbose=self.options.debug_log, wait_for_binary_proto=self.options.binary_protocol, jvm_args=self.options.jvm_args, profile_options=profile_options) is None:
                        details = ""
                        if not self.options.debug_log:
                            details = " (you can use --debug-log for more information)"
                        print(f"Error starting nodes, see above for details{details}", file=sys.stderr)
            except common.ArgumentError as e:
                print(str(e), file=sys.stderr)
                sys.exit(1)


class ClusterAddCmd(Cmd):

    def description(self):
        return "Add a new node to the current cluster"

    def get_parser(self):
        usage = "usage: ccm add [options] node_name"
        parser = self._get_default_parser(usage, self.description())
        parser.add_option('-b', '--auto-bootstrap', action="store_true", dest="bootstrap",
                          help="Set auto bootstrap for the node", default=False)
        parser.add_option('-s', '--seeds', action="store_true", dest="is_seed",
                          help="Configure this node as a seed", default=False)
        parser.add_option('-i', '--itf', type="string", dest="itfs",
                          help="Set host and port for the binary protocol and storage (format: host[:port])")
        parser.add_option('-l', '--storage-itf', type="string", dest="storage_itf",
                          help="Set the storage (cassandra internal) host and port for the node (format: host[:port])")
        parser.add_option('--binary-itf', type="string", dest="binary_itf",
                          help="Set the binary protocol host and port for the node (format: host[:port]).")
        parser.add_option('-j', '--jmx-port', type="string", dest="jmx_port",
                          help="JMX port for the node")
        parser.add_option('-r', '--remote-debug-port', type="string", dest="remote_debug_port",
                          help="Remote Debugging Port for the node", default="2000")
        parser.add_option('-n', '--token', type="string", dest="initial_token",
                          help="Initial token for the node", default=None)
        parser.add_option('-d', '--data-center', type="string", dest="data_center",
                          help="Datacenter name this node is part of", default=None)
        parser.add_option('--rack', type="string", dest="rack",
                          help="Rack name this node is part of", default=None)
        parser.add_option('--dse', action="store_true", dest="dse_node",
                          help="Add node to DSE Cluster", default=False)
        parser.add_option('--scylla', action="store_true", dest="scylla_node",
                          help="Add node to Scylla Cluster", default=False)
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, node_name=True, load_cluster=True, load_node=False)

        if options.itfs is None and (options.storage_itf is None or options.binary_itf is None):
            options.itfs = self.cluster.get_node_ip(len(self.cluster.nodelist())+1)

        if options.storage_itf is None:
            options.storage_itf = options.itfs
        if options.binary_itf is None:
            options.binary_itf = options.itfs

        self.storage = common.parse_interface(options.storage_itf, 7000)
        self.binary = common.parse_interface(options.binary_itf, 9042)

        used_binary_ips = [node.network_interfaces['binary'][0] for node in self.cluster.nodelist()]
        used_storage_ips = [node.network_interfaces['storage'][0] for node in self.cluster.nodelist()]

        if self.binary[0] in used_binary_ips or self.storage[0] in used_storage_ips:
            print("One of the ips is already in use choose another.", file=sys.stderr)
            parser.print_help()
            sys.exit(1)

        if options.jmx_port is None:
            options.jmx_port = self.cluster.get_node_jmx_port(len(self.cluster.nodelist())+1)

        if not options.scylla_node:
            used_jmx_ports = [node.jmx_port for node in self.cluster.nodelist()]
            if options.jmx_port in used_jmx_ports:
                print("This JMX port is already in use. Choose another.", file=sys.stderr)
                parser.print_help()
                sys.exit(1)

        self.jmx_port = options.jmx_port
        self.remote_debug_port = options.remote_debug_port
        self.initial_token = options.initial_token

    def run(self):
        if self.cluster.is_podman():
            print("ccm add is not supported for podman clusters yet; "
                  "recreate the cluster with the full topology instead",
                  file=sys.stderr)
            sys.exit(1)
        try:
            if self.options.scylla_node:
                if self.cluster.is_docker():
                    node_class = ScyllaDockerNode
                else:
                    node_class = ScyllaNode
                node = node_class(self.name, self.cluster, self.options.bootstrap, self.storage, self.jmx_port, self.remote_debug_port, self.initial_token, binary_interface=self.binary)
            elif self.options.dse_node:
                node = DseNode(self.name, self.cluster, self.options.bootstrap, self.storage, self.jmx_port, self.remote_debug_port, self.initial_token, binary_interface=self.binary)
            else:
                node = Node(self.name, self.cluster, self.options.bootstrap, self.storage, self.jmx_port, self.remote_debug_port, self.initial_token, binary_interface=self.binary)
            self.cluster.add(node, self.options.is_seed, data_center=self.options.data_center, rack=self.options.rack)
        except common.ArgumentError as e:
            print(str(e), file=sys.stderr)
            sys.exit(1)


class ClusterPopulateCmd(Cmd):

    def description(self):
        return "Add a group of new nodes with default options"

    def get_parser(self):
        usage = "usage: ccm populate -n <node count> {-d}"
        parser = self._get_default_parser(usage, self.description())
        parser.add_option('-n', '--nodes', type="string", dest="nodes",
                          help="Number of nodes to populate with (a single int or a colon-separate list of ints for multi-dc setups)")
        parser.add_option('-d', '--debug', action="store_true", dest="debug",
                          help="Enable remote debugging options", default=False)
        parser.add_option('--vnodes', action="store_true", dest="vnodes",
                          help="Populate using vnodes", default=False)
        parser.add_option('-i', '--ipprefix', type="string", dest="ipprefix",
                          help="Ipprefix to use to create the ip of a node")
        parser.add_option('-I', '--ip-format', type="string", dest="ipformat",
                          help="Format to use when creating the ip of a node (supports enumerating ipv6-type addresses like fe80::%d%lo0)")
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)
        if options.ipprefix and options.ipformat:
            parser.print_help()
            parser.error(f"{parser.get_option('-i')} and {parser.get_option('-I')} may not be used together")

        self.nodes = parse_populate_count(options.nodes)
        if self.nodes is None:
            parser.print_help()
            parser.error("Not a valid number of nodes. Did you use -n?")
            sys.exit(1)

    def run(self):
        try:
            if self.cluster.cassandra_version() >= "1.2" and self.options.vnodes:
                self.cluster.set_configuration_options({'num_tokens': 256})

            if not self.cluster.is_podman() and not (self.options.ipprefix or self.options.ipformat):
                self.options.ipformat = '127.0.0.%d'

            self.cluster.populate(self.nodes, self.options.debug, use_vnodes=self.options.vnodes, ipprefix=self.options.ipprefix, ipformat=self.options.ipformat)
        except common.ArgumentError as e:
            print(str(e), file=sys.stderr)
            sys.exit(1)


class ClusterListCmd(Cmd):

    def description(self):
        return "List existing clusters"

    def get_parser(self):
        usage = "usage: ccm list [options]"
        return self._get_default_parser(usage, self.description())

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args)

    def run(self):
        try:
            current = common.current_cluster_name(self.path)
        except Exception:
            current = ''

        for dir in os.listdir(self.path):
            if os.path.exists(os.path.join(self.path, dir, 'cluster.conf')):
                print(f" {'*' if current == dir else ' '}{dir}")


class ClusterSwitchCmd(Cmd):

    def description(self):
        return "Switch of current (active) cluster"

    def get_parser(self):
        usage = "usage: ccm switch [options] cluster_name"
        return self._get_default_parser(usage, self.description())

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, cluster_name=True)
        if not os.path.exists(os.path.join(self.path, self.name, 'cluster.conf')):
            print(f"{self.name} does not appear to be a valid cluster (use ccm list to view valid clusters)", file=sys.stderr)
            sys.exit(1)

    def run(self):
        common.switch_cluster(self.path, self.name)


class ClusterStatusCmd(Cmd):

    def description(self):
        return "Display status on the current cluster"

    def get_parser(self):
        usage = "usage: ccm status [options]"
        parser = self._get_default_parser(usage, self.description())
        parser.add_option('-v', '--verbose', action="store_true", dest="verbose",
                          help="Print full information on all nodes", default=False)
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)

    def run(self):
        self.cluster.show(self.options.verbose)


class ClusterRemoveCmd(Cmd):

    def description(self):
        return "Remove the current or specified cluster (delete all data)"

    def get_parser(self):
        usage = "usage: ccm remove [options] [cluster_name]"
        parser = self._get_default_parser(usage, self.description())
        parser.add_option('--keep-monitoring', action="store_true", dest="keep_monitoring",
                          help="Keep the monitoring stack (Prometheus, Grafana, Alertmanager) running after removing the cluster",
                          default=False)
        parser.add_option('--keep-loaders', action="store_true", dest="keep_loaders",
                          help="Keep loader containers running after removing the cluster",
                          default=False)
        return parser

    def validate(self, parser, options, args):
        self.other_cluster = None
        if len(args) > 0:
            # Setup to remove the specified cluster:
            Cmd.validate(self, parser, options, args)
            self.other_cluster = args[0]
            if not os.path.exists(os.path.join(
                    self.path, self.other_cluster, 'cluster.conf')):
                print("%s does not appear to be a valid cluster"
                       " (use ccm list to view valid clusters)"
                       % self.other_cluster, file=sys.stderr)
                sys.exit(1)
        else:
            # Setup to remove the current cluster:
            Cmd.validate(self, parser, options, args, load_cluster=True)

    def run(self):
        if self.other_cluster:
            # Remove the specified cluster:
            cluster = ClusterFactory.load(self.path, self.other_cluster)
            cluster.remove(keep_monitoring=self.options.keep_monitoring, keep_loaders=self.options.keep_loaders)
            # Remove CURRENT flag if the specified cluster is the current cluster:
            if self.other_cluster == common.current_cluster_name(self.path):
                os.remove(os.path.join(self.path, 'CURRENT'))
        else:
            # Remove the current cluster:
            self.cluster.remove(keep_monitoring=self.options.keep_monitoring, keep_loaders=self.options.keep_loaders)
            os.remove(os.path.join(self.path, 'CURRENT'))


class ClusterClearCmd(Cmd):

    def description(self):
        return "Clear the current cluster data (and stop all nodes)"

    def get_parser(self):
        usage = "usage: ccm clear [options]"
        parser = self._get_default_parser(usage, self.description())
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)

    def run(self):
        self.cluster.clear()


class ClusterLivesetCmd(Cmd):

    def description(self):
        return "Print a comma-separated list of addresses of running nodes (helpful in scripts)"

    def get_parser(self):
        usage = "usage: ccm liveset [options]"
        parser = self._get_default_parser(usage, self.description())
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)

    def run(self):
        storage_interfaces = [node.network_interfaces['storage'][0] for node in list(self.cluster.nodes.values()) if node.is_live()]
        print(",".join(storage_interfaces))


class ClusterSetdirCmd(Cmd):

    def description(self):
        return "Set the install directory (cassandra or dse) to use"

    def get_parser(self):
        usage = "usage: ccm setdir [options]"
        parser = self._get_default_parser(usage, self.description())
        parser.add_option('-v', "--version", type="string", dest="version",
                          help="Download and use provided cassandra or dse version. If version is of the form 'git:<branch name>', then the specified cassandra branch will be downloaded from the git repo and compiled. (takes precedence over --install-dir)", default=None)
        parser.add_option("--install-dir", type="string", dest="install_dir",
                          help="Path to the cassandra or dse directory to use [default %default]", default="./")
        parser.add_option('-n', '--node', type="string", dest="node",
                          help="Set directory only for the specified node")
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)

    def run(self):
        try:
            target = self.cluster
            if self.options.node:
                target = self.cluster.nodes.get(self.options.node)
                if not target:
                    print(f"Node not found: {self.options.node}")
                    return
            target.set_install_dir(install_dir=self.options.install_dir, version=self.options.version, verbose=True)
        except common.ArgumentError as e:
            print(str(e), file=sys.stderr)
            sys.exit(1)


class ClusterClearrepoCmd(Cmd):

    def description(self):
        return "Cleanup downloaded cassandra sources"

    def get_parser(self):
        usage = "usage: ccm clearrepo [options]"
        parser = self._get_default_parser(usage, self.description())
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args)

    def run(self):
        repository.clean_all()


class ClusterStartCmd(Cmd):

    def description(self):
        return "Start all the non started nodes of the current cluster"

    def get_parser(self):
        usage = "usage: ccm cluster start [options]"
        parser = self._get_default_parser(usage, self.description())
        parser.add_option('-v', '--verbose', action="store_true", dest="verbose",
                          help="Print standard output of cassandra process", default=False)
        parser.add_option('--no-wait', action="store_true", dest="no_wait",
                          help="Do not wait for cassandra node to be ready", default=False)
        parser.add_option('--wait-other-notice', action="store_true", dest="wait_other_notice",
                          help="Wait until all other live nodes of the cluster have marked this node UP", default=False)
        parser.add_option('--wait-for-binary-proto', action="store_true", dest="wait_for_binary_proto",
                          help="Wait for the binary protocol to start", default=False)
        parser.add_option('--jvm_arg', action="append", dest="jvm_args",
                          help="Specify a JVM argument", default=[])
        parser.add_option('--profile', action="store_true", dest="profile",
                          help="Start the nodes with yourkit agent (only valid with -s)", default=False)
        parser.add_option('--profile-opts', type="string", action="store", dest="profile_options",
                          help="Yourkit options when profiling", default=None)
        parser.add_option('--quiet-windows', action="store_true", dest="quiet_start", help="Pass -q on Windows 2.2.4+ and 3.0+ startup. Ignored on linux.", default=False)

        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)

    def run(self):
        try:
            profile_options = None
            if self.options.profile:
                profile_options = {}
                if self.options.profile_options:
                    profile_options['options'] = self.options.profile_options

            if len(self.cluster.nodes) == 0:
                print("No node in this cluster yet. Use the populate command before starting.")
                sys.exit(1)

            if self.cluster.start(no_wait=self.options.no_wait,
                                  wait_other_notice=self.options.wait_other_notice,
                                  wait_for_binary_proto=self.options.wait_for_binary_proto,
                                  verbose=self.options.verbose,
                                  jvm_args=self.options.jvm_args,
                                  profile_options=profile_options,
                                  quiet_start=self.options.quiet_start) is None:
                details = ""
                if not self.options.verbose:
                    details = " (you can use --verbose for more information)"
                print(f"Error starting nodes, see above for details{details}", file=sys.stderr)
                sys.exit(1)

        except NodeError as e:
            print(str(e), file=sys.stderr)
            if e.process is not None:
                if e.process.stderr is not None:
                    print("Standard error output is:", file=sys.stderr)
                    for line in e.process.stderr:
                        print(line.rstrip('\n'), file=sys.stderr)
            sys.exit(1)


class ClusterStopCmd(Cmd):

    def description(self):
        return "Stop all the nodes of the cluster"

    def get_parser(self):
        usage = "usage: ccm cluster stop [options] name"
        parser = self._get_default_parser(usage, self.description())
        parser.add_option('-v', '--verbose', action="store_true", dest="verbose",
                          help="Print nodes that were not running", default=False)
        parser.add_option('--no-wait', action="store_true", dest="no_wait",
                          help="Do not wait for the node to be stopped", default=False)
        parser.add_option('-g', '--gently', action="store_true", dest="gently",
                          help="Shut down gently (default)", default=True)
        parser.add_option('--not-gently', action="store_false", dest="gently",
                          help="Shut down immediately (kill -9)", default=True)
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)

    def run(self):
        try:
            not_running = self.cluster.stop(not self.options.no_wait, gently=self.options.gently)
            if self.options.verbose and len(not_running) > 0:
                sys.stdout.write("The following nodes were not running: ")
                for node in not_running:
                    sys.stdout.write(node.name + " ")
                print("")
        except NodeError as e:
            print(str(e), file=sys.stderr)
            sys.exit(1)


class _ClusterNodetoolCmd(Cmd):

    def get_parser(self):
        parser = self._get_default_parser(self.usage, self.description())
        return parser

    def description(self):
        return self.descr_text

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)

    def run(self):
        self.cluster.nodetool(self.nodetool_cmd)


class ClusterFlushCmd(_ClusterNodetoolCmd):
    usage = "usage: ccm cluster flush [options] name"
    nodetool_cmd = 'flush'
    descr_text = "Flush all (running) nodes of the cluster"


class ClusterCompactCmd(_ClusterNodetoolCmd):
    usage = "usage: ccm cluster compact [options] name"
    nodetool_cmd = 'compact'
    descr_text = "Compact all (running) node of the cluster"


class ClusterDrainCmd(_ClusterNodetoolCmd):
    usage = "usage: ccm cluster drain [options] name"
    nodetool_cmd = 'drain'
    descr_text = "Drain all (running) node of the cluster"


class ClusterStressCmd(Cmd):

    def description(self):
        return "Run stress using all live nodes"

    def get_parser(self):
        usage = "usage: ccm stress [options] [stress_options]"
        parser = self._get_default_parser(usage, self.description(), ignore_unknown_options=True)
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)
        self.stress_options = args + parser.get_ignored()

    def run(self):
        try:
            self.cluster.stress(self.stress_options)
        except Exception as e:
            print(e, file=sys.stderr)


class ClusterUpdateconfCmd(Cmd):

    def description(self):
        return "Update the cassandra config files for all nodes"

    def get_parser(self):
        usage = ("usage: ccm updateconf [options] [ new_setting | ...  ], "
                 "where new_setting should be a string of the form 'key:val'; "
                 "where 'key' is the name of an option, 'val' is the YAML representation of its value, "
                 "nested options can be separated with a period like 'client_encryption_options.enabled: false'")
        parser = self._get_default_parser(usage, self.description())
        parser.add_option('--no-hh', '--no-hinted-handoff', action="store_false",
                          dest="hinted_handoff", default=True, help="Disable hinted handoff")
        parser.add_option('--batch-cl', '--batch-commit-log', action="store_true",
                          dest="cl_batch", default=False, help="Set commit log to batch mode")
        parser.add_option('--rt', '--rpc-timeout', action="store", type='int',
                          dest="rpc_timeout", help="Set rpc timeout")
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)
        try:
            self.setting = common.parse_settings(args)
        except common.ArgumentError as e:
            print(str(e), file=sys.stderr)
            sys.exit(1)

    def run(self):
        self.setting['hinted_handoff_enabled'] = self.options.hinted_handoff

        if self.options.rpc_timeout is not None:
            if self.cluster.cassandra_version() < "1.2":
                self.setting['rpc_timeout_in_ms'] = self.options.rpc_timeout
            else:
                self.setting['read_request_timeout_in_ms'] = self.options.rpc_timeout
                self.setting['range_request_timeout_in_ms'] = self.options.rpc_timeout
                self.setting['write_request_timeout_in_ms'] = self.options.rpc_timeout
                self.setting['truncate_request_timeout_in_ms'] = self.options.rpc_timeout
                self.setting['request_timeout_in_ms'] = self.options.rpc_timeout

        self.cluster.set_configuration_options(values=self.setting, batch_commitlog=self.options.cl_batch)


class ClusterUpdatedseconfCmd(Cmd):

    def description(self):
        return "Update the dse config files for all nodes"

    def get_parser(self):
        usage = ("usage: ccm updatedseconf [options] [ new_setting | ...  ], "
                 "where new_setting should be a string of the form 'key:val'; "
                 "where 'key' is the name of an option, 'val' is the YAML representation of its value, "
                 "nested options can be separated with a period like 'client_encryption_options.enabled: false'")
        parser = self._get_default_parser(usage, self.description())
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)
        try:
            self.setting = common.parse_settings(args)
        except common.ArgumentError as e:
            print(str(e), file=sys.stderr)
            sys.exit(1)

    def run(self):
        self.cluster.set_dse_configuration_options(values=self.setting)

#
# Class implements the functionality of updating log4j-server.properties
# on ALL nodes by copying the given config into
# ~/.ccm/name-of-cluster/nodeX/conf/log4j-server.properties
#


class ClusterUpdatelog4jCmd(Cmd):

    def description(self):
        return "Update the Cassandra log4j-server.properties configuration file on all nodes"

    def get_parser(self):
        usage = "usage: ccm updatelog4j -p <log4j config>"
        parser = self._get_default_parser(usage, self.description(), ignore_unknown_options=True)
        parser.add_option('-p', '--path', type="string", dest="log4jpath",
                          help="Path to new Cassandra log4j configuration file")
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)
        try:
            self.log4jpath = options.log4jpath
            if self.log4jpath is None:
                raise KeyError("[Errno] -p or --path <path of new log4j congiguration file> is not provided")
        except common.ArgumentError as e:
            print(str(e), file=sys.stderr)
            sys.exit(1)
        except KeyError as e:
            print(str(e), file=sys.stderr)
            sys.exit(1)

    def run(self):
        try:
            self.cluster.update_log4j(self.log4jpath)
        except common.ArgumentError as e:
            print(str(e), file=sys.stderr)
            sys.exit(1)


class ClusterBulkloadCmd(Cmd):

    def description(self):
        return "Bulkload files into the cluster by connecting to some live node (if any)"

    def get_parser(self):
        usage = "usage: ccm bulkload [options] [sstable_dir]"
        parser = self._get_default_parser(usage, self.description(), ignore_unknown_options=True)
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)
        self.loader_options = parser.get_ignored() + args

    def run(self):
        self.cluster.bulkload(self.loader_options)


class ClusterScrubCmd(Cmd):

    def description(self):
        return "Scrub files"

    def get_parser(self):
        usage = "usage: ccm scrub [options] <keyspace> <cf>"
        parser = self._get_default_parser(usage, self.description(), ignore_unknown_options=True)
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)
        self.scrub_options = parser.get_ignored() + args

    def run(self):
        self.cluster.scrub(self.scrub_options)


class ClusterVerifyCmd(Cmd):

    def description(self):
        return "Verify files"

    def get_parser(self):
        usage = "usage: ccm verify [options] <keyspace> <cf>"
        parser = self._get_default_parser(usage, self.description(), ignore_unknown_options=True)
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)
        self.verify_options = parser.get_ignored() + args

    def run(self):
        self.cluster.verify(self.verify_options)


class ClusterSetlogCmd(Cmd):

    def description(self):
        return "Set log level (INFO, DEBUG, ...) with/without Java class for all node of the cluster - require a node restart"

    def get_parser(self):
        usage = "usage: ccm setlog [options] level"
        parser = self._get_default_parser(usage, self.description())
        parser.add_option('-c', '--class', type="string", dest="class_name", default=None,
                          help="Optional java class/package. Logging will be set for only this class/package if set")
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)
        if len(args) == 0:
            print('Missing log level', file=sys.stderr)
            parser.print_help()
            sys.exit(1)
        self.level = args[0]

    def run(self):
        try:
            self.cluster.set_log_level(self.level, self.options.class_name)
        except common.ArgumentError as e:
            print(str(e), file=sys.stderr)
            sys.exit(1)


class ClusterInvalidatecacheCmd(Cmd):

    def description(self):
        return "Destroys ccm's local git cache."

    def get_parser(self):
        usage = "usage: ccm invalidatecache"
        parser = self._get_default_parser(usage, self.description())
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args)

    def run(self):
        try:
            common.invalidate_cache()
        except Exception as e:
            print(str(e), file=sys.stderr)
            print("Error while deleting cache. Please attempt manually.")
            sys.exit(1)


class ClusterChecklogerrorCmd(Cmd):

    def description(self):
        return "Check for errors in log file of each node."

    def get_parser(self):
        usage = "usage: ccm checklogerror"
        parser = self._get_default_parser(usage, self.description())
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)

    def run(self):
        for node in self.cluster.nodelist():
            errors = node.grep_log_for_errors()
            for mylist in errors:
                for line in mylist:
                    print(line)


class ClusterShowlastlogCmd(Cmd):

    def description(self):
        return "Show the last.log for the most recent build through your $PAGER"

    def get_parser(self):
        usage = "usage: ccm showlastlog"
        return self._get_default_parser(usage, self.description())

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)

    def run(self):
        log = repository.lastlogfilename()
        pager = os.environ.get('PAGER', common.platform_pager())
        os.execvp(pager, (pager, log))


class ClusterJconsoleCmd(Cmd):

    def description(self):
        return "Opens jconsole client and connects to all running nodes"

    def get_parser(self):
        usage = "usage: ccm jconsole"
        return self._get_default_parser(usage, self.description())

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)

    def run(self):
        cmds = ["jconsole"] + [f"localhost:{node.jmx_port}" for node in list(self.cluster.nodes.values())]
        try:
            subprocess.call(cmds, stderr=sys.stderr)
        except OSError:
            print("Could not start jconsole. Please make sure jconsole can be found in your $PATH.")
            sys.exit(1)

class ClusterSctoolCmd(Cmd):
    usage = "usage: ccm node_name nodetool [options]"
    descr_text = "Run nodetool (connecting to node name)"


    def description(self):
        return "Run scylla sctool"

    def get_parser(self):
        usage = "usage: ccm sctool [options]"
        parser = self._get_default_parser(usage, self.description(), ignore_unknown_options=True)
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)
        self.sctool_options = args +  parser.get_ignored()

    def run(self):
        stdout, stderr = self.cluster.sctool(self.sctool_options)
        print(stderr)
        print(stdout)


class ClusterMonitoringCmd(Cmd):

    def description(self):
        return "Manage the scylla-monitoring stack for the current cluster"

    def get_parser(self):
        usage = "usage: ccm monitoring <subcommand> [options]\n\nSubcommands: start, stop, enable, disable, sync, status"
        parser = self._get_default_parser(usage, self.description())
        parser.add_option('--monitoring-dir', type="string", dest="monitoring_dir",
                          help="Path to scylla-monitoring checkout (default: SCYLLA_MONITORING_DIR env var)", default=None)
        parser.add_option('--grafana-port', type="int", dest="grafana_port",
                          help="Grafana port [default: cluster setting or 3000]", default=None)
        parser.add_option('--prometheus-port', type="int", dest="prometheus_port",
                          help="Prometheus port [default: cluster setting or 9090]", default=None)
        parser.add_option('--alertmanager-port', type="int", dest="alertmanager_port",
                          help="Alertmanager port [default: cluster setting or 9093]", default=None)
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)
        _validate_monitoring_dir(parser, options)
        if not isinstance(self.cluster, ScyllaCluster):
            print("Monitoring is only supported for Scylla clusters.", file=sys.stderr)
            sys.exit(1)
        if len(args) == 0:
            print("Missing monitoring subcommand (start, stop, enable, disable, sync, status)", file=sys.stderr)
            parser.print_help()
            sys.exit(1)
        self.subcmd = args[0]
        if self.subcmd not in ('start', 'stop', 'enable', 'disable', 'sync', 'status'):
            print(f"Unknown monitoring subcommand: {self.subcmd}", file=sys.stderr)
            parser.print_help()
            sys.exit(1)

    def run(self):
        subcmd = self.subcmd
        cluster = self.cluster

        if subcmd == 'start':
            self._do_start(cluster)
        elif subcmd == 'stop':
            self._do_stop(cluster)
        elif subcmd == 'enable':
            self._do_enable(cluster)
        elif subcmd == 'disable':
            self._do_disable(cluster)
        elif subcmd == 'sync':
            self._do_sync(cluster)
        elif subcmd == 'status':
            self._do_status(cluster)

    @staticmethod
    def _print_stack_info(stack):
        """Print Grafana and Prometheus host/port details."""
        grafana_host, grafana_port = stack.grafana_address()
        prometheus_host, prometheus_port = stack.prometheus_address()
        print(f"  Grafana:    {stack.grafana_url()} (host={grafana_host}, port={grafana_port})")
        print(f"  Prometheus: {stack.prometheus_url()} (host={prometheus_host}, port={prometheus_port})")

    def _running_stack(self, cluster):
        """The already-running stack (its own ports win over port options), else None."""
        cluster._reconnect_monitoring_stack()
        stack = cluster.monitoring_stack
        if not (stack and stack.is_running()):
            cluster.monitoring_stack = None  # a half-started one is replaced by start()
            return None
        if any(getattr(self.options, k, None) for k in ('grafana_port', 'prometheus_port', 'alertmanager_port')):
            print("Monitoring is already running; port options ignored (stop it first to change ports).",
                  file=sys.stderr)
        return stack

    def _get_or_create_stack(self, cluster):
        if cluster.monitoring_stack:
            return cluster.monitoring_stack
        monitoring_dir = self.options.monitoring_dir or cluster.monitoring_dir
        grafana_port = self.options.grafana_port or cluster.grafana_port
        prometheus_port = self.options.prometheus_port or cluster.prometheus_port
        alertmanager_port = self.options.alertmanager_port or cluster.alertmanager_port
        cluster.monitoring_stack = MonitoringStack(
            cluster,
            monitoring_dir=monitoring_dir,
            grafana_port=grafana_port,
            prometheus_port=prometheus_port,
            alertmanager_port=alertmanager_port,
            start_alertmanager=cluster.monitoring_alertmanager,
        )
        return cluster.monitoring_stack

    def _do_start(self, cluster):
        """Start monitoring for running cluster (manual mode)."""
        stack = self._running_stack(cluster)
        if stack:
            try:
                stack._wait_until_ready()  # live containers alone may be a stack that never got healthy
            except Exception as e:
                print(f"Monitoring containers are running but not healthy: {e}", file=sys.stderr)
                sys.exit(1)
            print("Monitoring is already running.")
            print(f"  Grafana:    {stack.grafana_url()}")
            print(f"  Prometheus: {stack.prometheus_url()}")
            return
        if self.options.monitoring_dir:
            # persist it like enable/create, so later automatic starts use the same checkout
            cluster.monitoring_dir = os.path.abspath(self.options.monitoring_dir)
            cluster._update_config()
        stack = self._get_or_create_stack(cluster)
        try:
            stack.start()
            print("Monitoring started.")
            print(f"  Grafana:    {stack.grafana_url()}")
            print(f"  Prometheus: {stack.prometheus_url()}")
        except Exception as e:
            print(f"Error starting monitoring: {e}", file=sys.stderr)
            sys.exit(1)

    def _do_stop(self, cluster):
        """Stop monitoring."""
        cluster._reconnect_monitoring_stack()
        if not cluster.monitoring_stack or not cluster.monitoring_stack.has_containers():
            print("Monitoring is not running.")
            return
        try:
            cluster.monitoring_stack.stop()
            print("Monitoring stopped.")
        except Exception as e:
            print(f"Error stopping monitoring: {e}", file=sys.stderr)
            sys.exit(1)

    def _do_enable(self, cluster):
        """Set auto mode, start monitoring if cluster has running nodes, sync targets."""
        cluster.monitoring_enabled = True
        # Persist monitoring dir and port overrides
        if self.options.monitoring_dir:
            cluster.monitoring_dir = os.path.abspath(self.options.monitoring_dir)
        running_stack = self._running_stack(cluster)
        if not running_stack:
            _apply_monitoring_ports(cluster, self.options, getattr(cluster, 'id', 0))
        cluster._update_config()

        # Start monitoring if any nodes are running (or just sync a stack that already is)
        if running_stack or any(n.is_running() for n in cluster.nodes.values()):
            stack = self._get_or_create_stack(cluster)
            if not stack.is_running():
                try:
                    stack.start()
                except Exception as e:
                    print(f"Automatic monitoring enabled, but startup failed: {e}", file=sys.stderr)
                    sys.exit(1)
            stack.update_targets()
            print("Automatic monitoring enabled and running.")
            print(f"  Grafana:    {stack.grafana_url()}")
            print(f"  Prometheus: {stack.prometheus_url()}")
        else:
            print("Automatic monitoring enabled. Will start when cluster starts.")

    def _do_disable(self, cluster):
        """Unset auto mode, stop monitoring."""
        cluster.monitoring_enabled = False
        cluster._update_config()

        cluster._reconnect_monitoring_stack()
        if cluster.monitoring_stack and cluster.monitoring_stack.has_containers():
            try:
                cluster.monitoring_stack.stop()
            except Exception as e:
                print(f"Warning: Failed to stop monitoring: {e}", file=sys.stderr)

        print("Automatic monitoring disabled.")

    def _do_sync(self, cluster):
        """Force-regenerate targets from current cluster state."""
        cluster._reconnect_monitoring_stack()
        if not cluster.monitoring_stack or not cluster.monitoring_stack.is_running():
            print("Monitoring is not running. Use 'ccm monitoring start' first.", file=sys.stderr)
            sys.exit(1)
        try:
            cluster.monitoring_stack.update_targets()
        except Exception as e:
            print(f"Error syncing monitoring targets: {e}", file=sys.stderr)
            sys.exit(1)
        print("Monitoring targets synced.")

    def _do_status(self, cluster):
        """Show monitoring status."""
        print(f"Automatic monitoring: {'enabled' if cluster.monitoring_enabled else 'disabled'}")
        if cluster.monitoring_stack and cluster.monitoring_stack.is_running():
            stack = cluster.monitoring_stack
            print(f"Monitoring stack:     running")
            self._print_stack_info(stack)
        else:
            # Check if containers might still be running from a previous session
            stack = MonitoringStack(
                cluster,
                monitoring_dir=cluster.monitoring_dir,
                grafana_port=cluster.grafana_port,
                prometheus_port=cluster.prometheus_port,
                alertmanager_port=cluster.alertmanager_port,
                start_alertmanager=cluster.monitoring_alertmanager,
                bind_address=getattr(cluster, 'monitoring_bind_address', None),
            )
            if stack.is_running():
                print(f"Monitoring stack:     running (from previous session)")
                self._print_stack_info(stack)
                # Reconnect the stack
                cluster.monitoring_stack = stack
            else:
                print(f"Monitoring stack:     not running")

        # Show target count
        targets_file = os.path.join(cluster.get_path(), 'monitoring', 'prometheus', 'targets', 'scylla_servers.yml')
        if os.path.exists(targets_file):
            import json
            try:
                with open(targets_file) as f:
                    targets = json.load(f)
                total = sum(len(entry.get('targets', [])) for entry in targets)
                print(f"  Targets:    {total} node(s)")
            except Exception as e:
                print(f"Warning: could not read monitoring targets: {e}", file=sys.stderr)


class ClusterLoadersCmd(Cmd):

    def description(self):
        return "Manage latte loader containers for the current podman cluster"

    def get_parser(self):
        usage = "usage: ccm loaders <subcommand> [options]\n\nSubcommands: add, remove, status, configure"
        parser = self._get_default_parser(usage, self.description())
        parser.add_option('--racks', type="string", dest="racks", default=None,
                          help="Comma-separated dc:rack=count list (add) or dc:rack list (remove), "
                               "e.g. dc1:rack1=5,dc1:rack2=3")
        parser.add_option('--image', type="string", dest="image", default=DEFAULT_LOADER_IMAGE,
                          help=f"Loader container image [default: {DEFAULT_LOADER_IMAGE}]")
        parser.add_option('--all', action="store_true", dest="all_loaders", default=False,
                          help="With 'remove': remove all loader containers")
        parser.add_option('--lb-policy', type="choice", choices=list(LB_POLICIES), dest="lb_policy",
                          default=DEFAULT_LB_POLICY,
                          help=f"With 'add': load-balancing policy for the new loaders -- which nodes "
                               f"their latte driver targets -- one of {LB_POLICIES} "
                               f"[default: {DEFAULT_LB_POLICY}]")
        parser.add_option('--workload', type="choice", choices=list(WORKLOAD_MODES), dest="workload_mode",
                          default=DEFAULT_WORKLOAD_MODE,
                          help=f"With 'add': workload mode for every rack given in this call "
                               f"(assigned per rack-group, not per loader), one of {list(WORKLOAD_MODES)} "
                               f"[default: {DEFAULT_WORKLOAD_MODE}]")
        parser.add_option('--keyspace-index', type="int", dest="keyspace_index", default=0,
                          help="With 'add': index of the target keyspace (0-based) for this rack-group "
                               "[default: 0]")
        parser.add_option('--table-index', type="int", dest="table_index", default=0,
                          help="With 'add': index of the target table within the keyspace (0-based) "
                               "for this rack-group [default: 0]")
        parser.add_option('--keyspaces', type="int", dest="keyspaces", default=None,
                          help="With 'configure': number of keyspaces for the latte workload")
        parser.add_option('--tables', type="int", dest="tables_per_keyspace", default=None,
                          help="With 'configure': number of tables per keyspace")
        parser.add_option('--replication-factor', type="int", dest="replication_factor", default=None,
                          help="With 'configure': replication factor for generated keyspaces "
                               "[default: min(3, nodes in the smallest DC)]")
        return parser

    def validate(self, parser, options, args):
        Cmd.validate(self, parser, options, args, load_cluster=True)
        if not isinstance(self.cluster, ScyllaPodmanCluster):
            print("Loaders are only supported for podman-based Scylla clusters.", file=sys.stderr)
            sys.exit(1)
        if len(args) == 0:
            print("Missing loaders subcommand (add, remove, status, configure)", file=sys.stderr)
            parser.print_help()
            sys.exit(1)
        self.subcmd = args[0]
        if self.subcmd not in ('add', 'remove', 'status', 'configure'):
            print(f"Unknown loaders subcommand: {self.subcmd}", file=sys.stderr)
            parser.print_help()
            sys.exit(1)

    def run(self):
        loader_set = self.cluster.get_loader_set()

        if self.subcmd == 'add':
            self._do_add(loader_set)
        elif self.subcmd == 'remove':
            self._do_remove(loader_set)
        elif self.subcmd == 'status':
            self._do_status(loader_set)
        elif self.subcmd == 'configure':
            self._do_configure(loader_set)

    @staticmethod
    def _parse_racks(spec):
        entries = []
        for item in spec.split(','):
            item = item.strip()
            if not item:
                continue
            dc_rack, _, count_str = item.partition('=')
            if count_str:
                try:
                    count = int(count_str)
                except ValueError:
                    raise ArgumentError(f"Invalid count in rack spec {item!r}: {count_str!r} is not an integer")
            else:
                count = 1
            if count < 1:
                raise ArgumentError(f"Invalid count in rack spec {item!r}: count must be >= 1")
            dc, sep, rack = dc_rack.partition(':')
            if not sep or not dc or not rack:
                raise ArgumentError(f"Invalid rack spec {item!r}, expected dc:rack[=count]")
            entries.append((dc, rack, count))
        return entries

    def _do_add(self, loader_set):
        if not self.options.racks:
            print("Missing --racks dc:rack=count[,...]", file=sys.stderr)
            sys.exit(1)
        try:
            entries = self._parse_racks(self.options.racks)
        except ArgumentError as e:
            print(str(e), file=sys.stderr)
            sys.exit(1)
        for dc, rack, count in entries:
            try:
                created = loader_set.add(dc, rack, count=count, image=self.options.image,
                                          lb_policy=self.options.lb_policy,
                                          workload_mode=self.options.workload_mode,
                                          keyspace_index=self.options.keyspace_index,
                                          table_index=self.options.table_index)
            except Exception as e:
                print(f"Error adding loaders to {dc}/{rack}: {e}", file=sys.stderr)
                sys.exit(1)
            for loader in created:
                print(f"Started {loader.container_name()} ({loader.ip}) in {dc}/{rack}, "
                      f"lb-policy={loader.lb_policy}, workload={loader.workload_mode} "
                      f"(keyspace {loader.keyspace_index}, table {loader.table_index})")

    def _do_remove(self, loader_set):
        if self.options.all_loaders and self.options.racks:
            print("--all and --racks are mutually exclusive", file=sys.stderr)
            sys.exit(1)
        if self.options.all_loaders:
            names = None
        elif not self.options.racks:
            print("Missing --racks dc:rack[,...] or --all", file=sys.stderr)
            sys.exit(1)
        elif '=' in self.options.racks:
            print("'remove' takes --racks dc:rack[,...] without counts", file=sys.stderr)
            sys.exit(1)
        else:
            try:
                entries = self._parse_racks(self.options.racks)
            except ArgumentError as e:
                print(str(e), file=sys.stderr)
                sys.exit(1)
            racks = {(dc, rack) for dc, rack, _ in entries}
            names = [n for n, l in loader_set.loaders.items() if (l.dc, l.rack) in racks]
            if not names:
                print(f"No loaders found in {self.options.racks}", file=sys.stderr)
                sys.exit(1)
        failed = loader_set.remove(names)
        if failed:
            print(f"Failed to remove loaders: {', '.join(failed)}", file=sys.stderr)
            sys.exit(1)
        print("Loaders removed.")

    def _do_status(self, loader_set):
        print(f"Schema config: {loader_set.schema_config}")
        if not loader_set.loaders:
            print("No loaders configured.")
            return
        for name, running in loader_set.status().items():
            loader = loader_set.loaders[name]
            print(f"{name}: {'running' if running else 'stopped'} ({loader.dc}/{loader.rack}, "
                  f"{loader.image}, lb-policy={loader.lb_policy}, workload={loader.workload_mode}, "
                  f"keyspace={loader.keyspace_index}, table={loader.table_index})")

    def _do_configure(self, loader_set):
        if (self.options.keyspaces is None and self.options.tables_per_keyspace is None
                and self.options.replication_factor is None):
            print(f"Current schema config: {loader_set.schema_config}")
            return
        try:
            loader_set.configure_schema(keyspaces=self.options.keyspaces,
                                         tables_per_keyspace=self.options.tables_per_keyspace,
                                         replication_factor=self.options.replication_factor)
        except ValueError as e:
            print(str(e), file=sys.stderr)
            sys.exit(1)
        print(f"Schema config updated: {loader_set.schema_config}")
