from scripts.cluster import Cluster, exercise


def test_cluster(tmp_path):
    exercise(Cluster(tmp_path))
