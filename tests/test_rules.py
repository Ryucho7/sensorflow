"""SensorFlow의 정상 결과와 격리·재처리 경계를 합성 데이터로 검증한다."""
import sys,pathlib,unittest
sys.path.insert(0,str(pathlib.Path(__file__).resolve().parents[1]/"src"))
from sensor import *


class Cases(unittest.TestCase):
    def test_order(self):
        self.assertEqual(stream(0,"gap")["missing"],[8])
        result=stream(1,"recover")
        self.assertEqual((result["missing"],result["duplicates"],result["late"]),([],1,1))
        self.assertEqual(len(result["points"]),10)

    def test_collision(self):
        with self.assertRaises(ValueError):
            reconcile([sample(0,10),sample(0,10,True)],10)
