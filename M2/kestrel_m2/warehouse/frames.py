"""Explicit warehouse representation, before strict non-coercing validation."""
import pandas as pd

from kestrel_m2.contracts.schemas import WAREHOUSE_LAYOUT, WAREHOUSE_REQUIRED


def typed_frame(name, frame):
    layout = WAREHOUSE_LAYOUT[name]
    expected = {column for names in layout.values() for column in names.split()}
    extra = set(frame.columns) - expected
    missing = set(WAREHOUSE_REQUIRED[name].split()) - set(frame.columns)
    if extra or missing:
        raise ValueError(f'{name}: unexpected columns {sorted(extra)}, missing required columns {sorted(missing)}')
    out = frame.copy()
    for dtype, names in layout.items():
        for column in names.split():
            value = out[column] if column in out else pd.Series(None, index=out.index, dtype=object)
            if dtype == 'UTC':
                value = pd.to_datetime(value, utc=True).astype('datetime64[ns, UTC]')
            elif dtype in ('int64', 'Int64', 'float64'):
                value = pd.to_numeric(value, errors='raise')
                if dtype != 'float64' and not value.dropna().mod(1).eq(0).all():
                    raise ValueError(f'{name}.{column}: fractional integer')
                value = value.astype(dtype)
            elif dtype in ('bool','boolean'):
                value = value.astype('boolean').astype(dtype)
            else:
                value = value.astype(object).where(value.notna(), None)
            out[column] = value
    return out
