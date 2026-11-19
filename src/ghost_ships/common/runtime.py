"""Selected-runtime configuration. No Spark import or filesystem changes at import time."""
from pathlib import Path
from .io import lake_path

LAYERS = ('raw', 'bronze', 'silver', 'gold', 'reference', 'checkpoints')


def resolve_runtime_paths(config):
    result = {layer: lake_path(config, layer) for layer in LAYERS}
    suffix = config.get('streaming', {}).get('checkpoint_suffix', 'checkpoints/live')
    if (not isinstance(suffix, str) or not suffix or suffix.startswith('/')
            or any(c in suffix for c in (':', '\\', '?', '#', '%'))
            or any(part in ('', '.', '..') for part in suffix.split('/'))
            or suffix.split('/')[0] != 'checkpoints'):
        raise ValueError('checkpoint_suffix must be a relative path under checkpoints/')
    result['stream_checkpoint'] = config['data_root'].rstrip('/') + '/' + suffix
    return result


def load_config(path, data_root=None):
    """Load the project YAML using the pinned selected-runtime dependency."""
    import yaml
    with Path(path).open(encoding='utf-8') as source:
        config = yaml.safe_load(source)
    if not isinstance(config, dict):
        raise ValueError('configuration must be a mapping')
    config = dict(config)
    if data_root is not None:
        config['data_root'] = data_root
    resolve_runtime_paths(config)
    return config
