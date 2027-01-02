import re
import unittest

from scripts.kernel_shards import PARTS, category, discover, partition, pattern, validate


class KernelShards(unittest.TestCase):
    def test_exact_coverage(self):
        names = discover([])
        for extra in [[], ["TestNew"], ["ExampleNew"], ["FuzzNew"]]:
            inventory = names + extra
            parts = partition(inventory)
            self.assertEqual(len(parts), PARTS)
            self.assertEqual(parts, partition(inventory[::-1]))
            selectors = [re.compile(pattern(part)) for part in parts]
            for name in inventory:
                self.assertEqual(sum(bool(s.fullmatch(name)) for s in selectors), 1, name)
            for group in range(3):
                counts = [sum(category(n) == group for n in p) for p in parts]
                self.assertLessEqual(max(counts) - min(counts), 1)

    def test_invalid_assignments(self):
        names = [f"Test{i}" for i in range(PARTS + 1)]
        with self.assertRaises(ValueError):
            partition(names[:PARTS - 1])
        with self.assertRaises(ValueError):
            validate(names, partition(names[:-1]))
        with self.assertRaises(ValueError):
            partition(names + names[:1])
