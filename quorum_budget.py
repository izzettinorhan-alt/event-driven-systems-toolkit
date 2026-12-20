"""Static failure-domain arithmetic, not a Raft simulator."""
from itertools import combinations


def majority(members):
    if type(members) is not int or members < 1:
        raise ValueError("positive integer membership required")
    return members // 2 + 1


def possible_progress(placement, failed_domains):
    """Necessary capacity condition only; not an election or durability test."""
    if not placement or any(not x for x in placement):
        raise ValueError("nonempty member domains required")
    failed = set(failed_domains)
    return sum(d not in failed for d in placement) >= majority(len(placement))


def blocking_domain_sets(placement):
    domains = sorted(set(placement))
    result = []
    for n in range(1, len(domains) + 1):
        for group in combinations(domains, n):
            g = frozenset(group)
            if not possible_progress(placement, g) and not any(
                old <= g for old in result
            ):
                result.append(g)
    return tuple(result)
