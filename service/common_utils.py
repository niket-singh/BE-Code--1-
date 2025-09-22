import re


def remove_suffix(log):
    return re.sub(r"-[A-Z]{2}$", "", log)
