//! Celle del modello C. Gli esagoni servono anche alla variante griglia di A e B (vedi aoi.rs).
//!
//! La variante quadrati usa quadrati di lato 140. La variante esagoni usa esagoni regolari
//! con due lati orizzontali e centri adiacenti a 140 pixel (lato 140/√3). Un bot pubblica nella
//! cella che lo contiene e il client si iscrive alle celle che il suo cerchio interseca
//! (`client/src/network/spatial.ts`): in media 8,6 celle invece delle 9 del blocco 3 × 3 di
//! quadrati, con un'area osservata di circa 2,4 volte il cerchio invece di 2,9.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Geometry {
	Square,
	Hex,
}

impl Geometry {
	/// Geometria indicata in `VARIANTE` (quadrati o esagoni); senza la variabile, quadrati.
	pub fn from_env() -> Result<Self, String> {
		match std::env::var("VARIANTE").unwrap_or_default().as_str() {
			"" | "quadrati" => Ok(Self::Square),
			"esagoni" => Ok(Self::Hex),
			other => Err(format!("VARIANTE={other} non valida per C: usa quadrati o esagoni")),
		}
	}
	/// Nome della cella che contiene (x, y), parte del percorso della traccia del bot:
	/// `cell-X-Y` per i quadrati, `hex-Q-R` per gli esagoni.
	pub fn cell(self, x: f64, y: f64, cell_size: f64) -> String {
		match self {
			Self::Square => format!("cell-{}-{}", (x / cell_size).floor() as i64, (y / cell_size).floor() as i64),
			Self::Hex => {
				let (q, r) = hex_coordinates(x, y, cell_size);
				format!("hex-{q}-{r}")
			}
		}
	}
}

/// Coordinate assiali (q, r) dell'esagono che contiene (x, y). Il centro della cella (q, r) è in
/// (1,5·lato·q, cell_size·(r + q/2)). Il punto si porta in coordinate frazionarie e si arrotonda
/// alla cella più vicina con le coordinate cubiche (q + r + s = 0): si arrotondano tutte e tre e
/// si ricalcola quella che si è spostata di più. Formule e arrotondamento (`floor(v + 0,5)`, come
/// `Math.round`) sono gli stessi di `client/src/network/spatial.ts`.
pub fn hex_coordinates(x: f64, y: f64, cell_size: f64) -> (i64, i64) {
	let side = cell_size / 3.0_f64.sqrt();
	let q = 2.0 * x / (3.0 * side);
	let r = (-x / 3.0 + 3.0_f64.sqrt() * y / 3.0) / side;
	let s = -q - r;
	let (mut rq, mut rr, rs) = ((q + 0.5).floor(), (r + 0.5).floor(), (s + 0.5).floor());
	let (dq, dr, ds) = ((rq - q).abs(), (rr - r).abs(), (rs - s).abs());
	if dq > dr && dq > ds {
		rq = -rr - rs;
	} else if dr > ds {
		rr = -rq - rs;
	}
	(rq as i64, rr as i64)
}

/// Le celle esagonali che il cerchio di centro (x, y) e raggio `radius` interseca: la cella che
/// contiene il centro e ogni cella con almeno un lato a distanza non superiore al raggio. Con
/// raggio uguale a `cell_size` sono da 7 a 9, in media 8,6. È la stessa funzione di
/// `hexCellsInRadius` in `client/src/network/spatial.ts`, con le celle nello stesso ordine.
pub fn hex_cells_in_radius(x: f64, y: f64, radius: f64, cell_size: f64) -> Vec<(i64, i64)> {
	let side = cell_size / 3.0_f64.sqrt();
	let own = hex_coordinates(x, y, cell_size);
	let mut cells = Vec::new();
	// Intervallo di q e r che contiene sicuramente tutte le celle vicine.
	let min_q = ((x - radius - side) / (1.5 * side)).floor() as i64;
	let max_q = ((x + radius + side) / (1.5 * side)).ceil() as i64;
	for q in min_q..=max_q {
		let min_r = ((y - radius - cell_size / 2.0) / cell_size - q as f64 / 2.0).floor() as i64;
		let max_r = ((y + radius + cell_size / 2.0) / cell_size - q as f64 / 2.0).ceil() as i64;
		for r in min_r..=max_r {
			let vertices = hex_vertices(q, r, cell_size);
			// Distanza dal centro del cerchio a ciascun lato, come segmento.
			let intersects = (q, r) == own
				|| (0..6).any(|i| {
					let (a, b) = (vertices[i], vertices[(i + 1) % 6]);
					let (dx, dy) = (b.0 - a.0, b.1 - a.1);
					let t = (((x - a.0) * dx + (y - a.1) * dy) / (dx * dx + dy * dy)).clamp(0.0, 1.0);
					(x - a.0 - t * dx).hypot(y - a.1 - t * dy) <= radius + 1e-9
				});
			if intersects {
				cells.push((q, r));
			}
		}
	}
	cells
}

/// I sei vertici della cella (q, r).
fn hex_vertices(q: i64, r: i64, cell_size: f64) -> [(f64, f64); 6] {
	let side = cell_size / 3.0_f64.sqrt();
	let (cx, cy) = (1.5 * side * q as f64, cell_size * (r as f64 + q as f64 / 2.0));
	std::array::from_fn(|i| {
		let angle = i as f64 * std::f64::consts::PI / 3.0;
		(cx + side * angle.cos(), cy + side * angle.sin())
	})
}

#[cfg(test)]
mod tests {
	use super::*;
	#[test]
	fn square_baseline_and_hex_centers() {
		assert_eq!(Geometry::Square.cell(139.9, 140.0, 140.0), "cell-0-1");
		for q in -20..20 {
			for r in -20..20 {
				let x = 1.5 * 140.0 / 3.0_f64.sqrt() * q as f64;
				let y = 140.0 * (r as f64 + q as f64 / 2.0);
				assert_eq!(hex_coordinates(x, y, 140.0), (q, r));
			}
		}
	}

	// Stesse celle, nello stesso ordine, calcolate da hexCellsInRadius nel client.
	#[test]
	fn hex_cells_in_radius_match_the_client() {
		type Case = ((f64, f64), &'static [(i64, i64)]);
		let cases: [Case; 4] = [
			((500.0, 500.0), &[(3, 1), (3, 2), (3, 3), (4, 1), (4, 2), (4, 3), (5, 0), (5, 1), (5, 2)]),
			((10.0, 10.0), &[(-1, 0), (-1, 1), (0, -1), (0, 0), (0, 1), (1, -1), (1, 0)]),
			((999.0, 3.0), &[(7, -4), (7, -3), (8, -5), (8, -4), (8, -3), (9, -5), (9, -4), (10, -5)]),
			((333.3, 721.7), &[(1, 5), (2, 3), (2, 4), (2, 5), (3, 3), (3, 4), (3, 5), (4, 3), (4, 4)]),
		];
		for ((x, y), expected) in cases {
			assert_eq!(hex_cells_in_radius(x, y, 140.0, 140.0), expected, "({x}, {y})");
		}
	}
}
