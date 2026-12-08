import json


def encode(value):
    return json.dumps(value, ensure_ascii=True, separators=(",", ":"),
                      sort_keys=True, allow_nan=False).encode("ascii")


def decode(data):
    def unique(pairs):
        obj = {}
        for key, value in pairs:
            if key in obj:
                raise ValueError("重复的 JSON 字段")
            obj[key] = value
        return obj

    def reject_constant(value):
        raise ValueError(f"不支持的 JSON 值 {value}")

    return json.loads(data.decode("utf-8"), object_pairs_hook=unique,
                      parse_constant=reject_constant)
